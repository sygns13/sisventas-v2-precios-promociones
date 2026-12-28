//go:build e2e

package e2e_test

// Acceso al stack local: Traefik por HTTPS, las bases con sus roles y el gRPC
// interno.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sygns13/sisventas-v2-libs-go/auth/testkit/kc"
)

func env(t *testing.T, k, def string) string {
	t.Helper()
	if v := os.Getenv(k); v != "" {
		return v
	}
	if def == "" {
		t.Fatalf("falta la variable %s: correr con task e2e", k)
	}
	return def
}

// clienteHTTP resuelve *.<dominio> a 127.0.0.1 (Windows no resuelve
// *.localhost fuera del navegador).
func clienteHTTP(t *testing.T) *http.Client {
	destino := net.JoinHostPort("127.0.0.1", env(t, "SV_HTTPS_PORT", "443"))
	d := &net.Dialer{Timeout: 5 * time.Second}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = func(ctx context.Context, red, _ string) (net.Conn, error) { return d.DialContext(ctx, red, destino) }
	return &http.Client{Transport: tr, Timeout: 20 * time.Second}
}

type obj = map[string]any

// api llama a los servicios por Traefik con el token de un usuario.
type api struct {
	base string // https://app.<dominio>/api
	c    *http.Client
	tok  string
}

// pedir envía cuerpo (nil = vacío), exige el estado y decodifica la respuesta
// en v si no es nil. version > 0 va en If-Match.
func (a api) pedir(t *testing.T, metodo, ruta string, version int, cuerpo any, estado int, v any) {
	t.Helper()
	b := []byte{}
	if cuerpo != nil {
		var err error
		if b, err = json.Marshal(cuerpo); err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequestWithContext(t.Context(), metodo, a.base+ruta, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	if a.tok != "" {
		req.Header.Set("Authorization", "Bearer "+a.tok)
	}
	if version > 0 {
		req.Header.Set("If-Match", fmt.Sprintf(`"%d"`, version))
	}
	res, err := a.c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	r, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != estado {
		t.Fatalf("%s %s = %d %s, se esperaba %d", metodo, ruta, res.StatusCode, r, estado)
	}
	if v != nil {
		if err := json.Unmarshal(r, v); err != nil {
			t.Fatalf("%s %s: %v: %s", metodo, ruta, err, r)
		}
	}
}

// crear da de alta un recurso y devuelve su id.
func (a api) crear(t *testing.T, ruta string, cuerpo any) string {
	t.Helper()
	var m struct{ ID string }
	a.pedir(t, http.MethodPost, ruta, 0, cuerpo, http.StatusCreated, &m)
	return m.ID
}

// conectar abre la base de un servicio con uno de sus roles.
func conectar(t *testing.T, svc, rol string) *pgx.Conn {
	t.Helper()
	u := url.URL{
		Scheme: "postgres",
		User: url.UserPassword(svc+"_"+rol,
			env(t, "SV_PG_"+strings.ToUpper(svc)+"_"+strings.ToUpper(rol)+"_PASSWORD", "")),
		Host:     net.JoinHostPort("127.0.0.1", env(t, "SV_PG_PORT", "56432")),
		Path:     svc,
		RawQuery: "sslmode=disable",
	}
	// Sin el contexto de la prueba: la limpieza conecta cuando ya terminó.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, u.String())
	if err != nil {
		t.Fatalf("conectar como %s_%s (¿SV_PUBLICAR_PUERTOS=1?): %v", svc, rol, err)
	}
	return c
}

// enB corre fn en la base de un servicio con uno de sus roles y la empresa B
// fijada. Para leer, app: en precios, el owner ve listas_precios y r_tenant de
// todas las empresas (migración 00004).
func enB(t *testing.T, svc, rol string, fn func(context.Context, pgx.Tx) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 20*time.Second)
	defer cancel()
	c := conectar(t, svc, rol)
	defer func() { _ = c.Close(ctx) }()
	if err := pgx.BeginFunc(ctx, c, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant_id', $1, true)", kc.TenantB.String()); err != nil {
			return err
		}
		return fn(ctx, tx)
	}); err != nil {
		t.Fatalf("base %s: %v", svc, err)
	}
}

// existe dice si la consulta (SELECT de un booleano) da true en la empresa B.
func existe(t *testing.T, svc, consulta string, args ...any) (si bool) {
	t.Helper()
	enB(t, svc, "app", func(ctx context.Context, tx pgx.Tx) error { return tx.QueryRow(ctx, consulta, args...).Scan(&si) })
	return si
}

// esperar repite listo cada 200 ms hasta que da true; a los 20 s falla.
func esperar(t *testing.T, que string, listo func() bool) {
	t.Helper()
	for lim := time.Now().Add(20 * time.Second); !listo(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(lim) {
			t.Fatalf("no llegó a tiempo: %s", que)
		}
	}
}

// cotizacion es la respuesta de Cotizar en JSON de protobuf.
type cotizacion struct {
	Lineas []struct {
		LineaID, ListaID, PromocionID, OrigenDescuento, PrecioUnitario, Descuento  string
		BaseImponible, TasaIgv, Igv, Isc, Icbper, Total, AfectacionIgv, CodigoTasa string
	}
	Totales struct{ Gravado, Igv, Descuentos, Total string }
}

// cotizar llama al gRPC de precios, que solo está en sv-internal, con k6
// (cotizar.js). El secreto y los pedidos van por el entorno, no en argv.
func cotizar(t *testing.T, pedidos ...obj) []cotizacion {
	t.Helper()
	b, err := json.Marshal(pedidos)
	if err != nil {
		t.Fatal(err)
	}
	aqui, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	env(t, "SV_IDP_CLIENT_VENTAS_SECRET", "")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--network", "sv-internal",
		"-v", aqui+":/e2e:ro", "-v", filepath.Join(aqui, "..", "contratos", "proto")+":/proto:ro",
		"-e", "SV_IDP_CLIENT_VENTAS_SECRET", "-e", "PEDIDOS", "-e", "DESTINO=precios:9090",
		"-e", "TOKEN_URL=http://keycloak:8080/realms/sisventas/protocol/openid-connect/token",
		env(t, "SV_IMG_K6", ""), "run", "--quiet", "--summary-mode=disabled", "--log-format=raw", "--log-output=stdout",
		"/e2e/cotizar.js")
	cmd.Env = append(os.Environ(), "PEDIDOS="+string(b))
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("k6: %v: %s%s", err, out.String(), errb.String())
	}
	var rs []struct {
		Estado    int
		Error     string
		Respuesta cotizacion
	}
	if err := json.Unmarshal(out.Bytes(), &rs); err != nil || len(rs) != len(pedidos) {
		t.Fatalf("Cotizar: %v: %s%s", err, out.String(), errb.String())
	}
	cs := make([]cotizacion, len(rs))
	for i, r := range rs {
		if r.Estado != 0 {
			t.Fatalf("Cotizar %d: estado gRPC %d: %s", i, r.Estado, r.Error)
		}
		cs[i] = r.Respuesta
	}
	return cs
}
