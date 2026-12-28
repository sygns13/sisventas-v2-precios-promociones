// Package clientego prueba el gRPC de Precios desde Go, como lo llamarán Ventas y
// Compras. No se corre solo: lo lanza `task test:go`, que levanta el servicio con
// los casos dorados de contratos/fixtures/calculo.
package clientego

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "github.com/sygns13/sisventas-v2-precios-promociones/cliente-go/pb/sv/precios/v1"
)

// plazo de cada llamada: holgado, porque la prueba no mide tiempos (Ventas usará 300 ms).
const plazo = 10 * time.Second

type caso struct {
	Nombre           string          `json:"nombre"`
	Cotizar          json.RawMessage `json:"cotizar"`
	Impuestos        json.RawMessage `json:"impuestos"`
	Esperado         json.RawMessage `json:"esperado"`
	EsperadoDeCompra json.RawMessage `json:"esperadoDeCompra"`
}

func variable(t *testing.T, nombre string) string {
	t.Helper()
	v := os.Getenv(nombre)
	if v == "" {
		t.Skipf("falta %s: correr con task test:go", nombre)
	}
	return v
}

func cliente(t *testing.T) pb.MotorPreciosServiceClient {
	t.Helper()
	c, err := grpc.NewClient(variable(t, "SV_PRUEBA_GRPC"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return pb.NewMotorPreciosServiceClient(c)
}

func contexto(t *testing.T, cuenta string) context.Context {
	t.Helper()
	ctx, cancelar := context.WithTimeout(t.Context(), plazo)
	t.Cleanup(cancelar)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+variable(t, "SV_PRUEBA_"+cuenta))
}

func casos(t *testing.T) []caso {
	t.Helper()
	b, err := os.ReadFile(variable(t, "SV_PRUEBA_CASOS"))
	if err != nil {
		t.Fatal(err)
	}
	var c []caso
	if err := json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	if len(c) < 35 {
		t.Fatalf("solo %d casos", len(c))
	}
	return c
}

func leer(t *testing.T, b []byte, m proto.Message) {
	t.Helper()
	if err := protojson.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
}

// opcional: el vacío de protobuf es null en los fixtures.
func opcional[T any](hay string, v T) any {
	if hay == "" {
		return nil
	}
	return v
}

func documento(lineas []*pb.LineaCalculada, t *pb.Totales) any {
	ls := make([]any, 0, len(lineas))
	for _, l := range lineas {
		ls = append(ls, map[string]any{
			"lineaId": l.GetLineaId(), "valorUnitario": l.GetValorUnitario(), "precioUnitario": l.GetPrecioUnitario(),
			"descuento": l.GetDescuento(), "origenDescuento": l.GetOrigenDescuento(),
			"promocionId":      opcional(l.GetPromocionId(), l.GetPromocionId()),
			"promocionVersion": opcional(l.GetPromocionId(), l.GetPromocionVersion()),
			"baseImponible":    l.GetBaseImponible(), "afectacionIgv": l.GetAfectacionIgv(),
			"codigoTasa":  opcional(l.GetCodigoTasa(), l.GetCodigoTasa()),
			"tasaVersion": opcional(l.GetCodigoTasa(), l.GetTasaVersion()),
			"tasaIgv":     l.GetTasaIgv(), "igv": l.GetIgv(), "isc": l.GetIsc(), "baseIsc": l.GetBaseIsc(),
			"sistemaIsc": opcional(l.GetSistemaIsc(), l.GetSistemaIsc()),
			"tasaIsc":    opcional(l.GetTasaIsc(), l.GetTasaIsc()),
			"icbper":     l.GetIcbper(), "total": l.GetTotal(),
			"listaId": l.GetListaId(), "listaVersion": l.GetListaVersion(), "precioManual": l.GetPrecioManual(),
		})
	}
	return map[string]any{"lineas": ls, "totales": map[string]any{
		"gravado": t.GetGravado(), "exonerado": t.GetExonerado(), "inafecto": t.GetInafecto(), "afectoIsc": t.GetAfectoIsc(),
		"igv": t.GetIgv(), "isc": t.GetIsc(), "icbper": t.GetIcbper(), "descuentos": t.GetDescuentos(), "total": t.GetTotal(),
	}}
}

// rechazo devuelve los errores por línea de los detalles del status.
func rechazo(t *testing.T, err error) any {
	t.Helper()
	s := status.Convert(err)
	if s.Code() != codes.FailedPrecondition || len(s.Details()) != 1 {
		t.Fatalf("status inesperado: %v", err)
	}
	d, ok := s.Details()[0].(*pb.DetalleRechazo)
	if !ok {
		t.Fatalf("detalle inesperado: %v", s.Details()[0])
	}
	es := []any{}
	for _, e := range d.GetErrores() {
		es = append(es, map[string]any{"lineaId": e.GetLineaId(), "codigo": e.GetCodigo()})
	}
	return map[string]any{"errores": es}
}

func comparar(t *testing.T, obtenido any, esperado []byte) {
	t.Helper()
	b, err := json.Marshal(obtenido)
	if err != nil {
		t.Fatal(err)
	}
	var o, e any
	if err := json.Unmarshal(b, &o); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(esperado, &e); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(o, e) {
		t.Errorf("obtenido %s\nesperado %s", b, esperado)
	}
}

func TestCasosDorados(t *testing.T) {
	c := cliente(t)
	compras := 0
	for _, x := range casos(t) {
		t.Run(x.Nombre, func(t *testing.T) {
			v := &pb.CotizarRequest{}
			leer(t, x.Cotizar, v)
			r, err := c.Cotizar(contexto(t, "VENTAS"), v)
			if err != nil {
				comparar(t, rechazo(t, err), x.Esperado)
			} else {
				comparar(t, documento(r.GetLineas(), r.GetTotales()), x.Esperado)
			}
			if string(x.Impuestos) == "null" {
				return
			}
			compras++
			i := &pb.CalcularImpuestosRequest{}
			leer(t, x.Impuestos, i)
			ri, err := c.CalcularImpuestos(contexto(t, "COMPRAS"), i)
			if err != nil {
				comparar(t, rechazo(t, err), x.EsperadoDeCompra)
			} else {
				comparar(t, documento(ri.GetLineas(), ri.GetTotales()), x.EsperadoDeCompra)
			}
		})
	}
	if compras < 10 {
		t.Errorf("solo %d casos de compra", compras)
	}
}

func TestTokenDeUsuarioRechazado(t *testing.T) {
	v := &pb.CotizarRequest{}
	leer(t, casos(t)[0].Cotizar, v)
	if _, err := cliente(t).Cotizar(contexto(t, "USUARIO"), v); status.Code(err) != codes.PermissionDenied {
		t.Errorf("usuario: %v", err)
	}
	if _, err := cliente(t).Cotizar(contexto(t, "COMPRAS"), v); status.Code(err) != codes.PermissionDenied {
		t.Errorf("otra cuenta de servicio: %v", err)
	}
}

// El detalle de un rechazo va en los trailers: el más grande también debe llegar.
func TestRechazoDeMilLineas(t *testing.T) {
	v := &pb.CotizarRequest{}
	leer(t, casos(t)[0].Cotizar, v)
	l := v.GetLineas()[0]
	l.Descuento = &pb.DescuentoManual{Valor: &pb.DescuentoManual_Porcentaje{Porcentaje: "101"}}
	v.Lineas = nil
	for n := range 1000 {
		x := proto.CloneOf(l)
		x.LineaId = fmt.Sprintf("01938f00-0000-7000-8000-%012d", n)
		v.Lineas = append(v.Lineas, x)
	}
	_, err := cliente(t).Cotizar(contexto(t, "VENTAS"), v)
	s := status.Convert(err)
	if s.Code() != codes.FailedPrecondition || len(s.Details()) != 1 {
		t.Fatalf("status inesperado: %v", err)
	}
	if n := len(s.Details()[0].(*pb.DetalleRechazo).GetErrores()); n != 1000 {
		t.Errorf("%d errores", n)
	}
}

// Los stubs corresponden al .proto de contratos/proto (task cliente-go:gen).
func TestStubsAlDia(t *testing.T) {
	b, err := os.ReadFile("../contratos/proto/sv/precios/v1/precios.proto")
	if err != nil {
		t.Fatal(err)
	}
	suma := sha256.Sum256(b)
	sellada, err := os.ReadFile("pb/PROTO.sha256")
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(suma[:]) != strings.Fields(string(sellada))[0] {
		t.Error("stubs viejos: task cliente-go:gen")
	}
}
