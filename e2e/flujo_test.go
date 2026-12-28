//go:build e2e

// Package e2e_test prueba precios de punta a punta contra el stack local
// (task e2e, 06-precios-promociones T10). Requiere `task up:precios` en
// ../plataforma y la semilla de usuarios (en ../identidad: `task k6 --
// semilla.js`). El Taskfile carga ../plataforma/.env y versions.env.
package e2e_test

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sygns13/sisventas-v2-libs-go/auth/testkit/kc"
)

// prefijo de los códigos y nombres que crea la prueba.
const prefijo = "E2E-PRE-"

// lima: las fechas del negocio (ADR-012). Perú no tiene horario de verano.
var lima = time.FixedZone("America/Lima", -5*60*60)

// limpiar borra de B lo creado con prefijo, también en corridas abortadas.
// Quedan el outbox, la auditoría y las réplicas (dadas de baja si la prueba
// llegó al final).
func limpiar(t *testing.T) {
	t.Helper()
	const (
		lista = "(SELECT id FROM listas_precios WHERE tenant_id = $2 AND starts_with(nombre, $1))"
		promo = "(SELECT id FROM promociones WHERE tenant_id = $2 AND starts_with(nombre, $1))"
		prod  = "(SELECT id FROM productos WHERE tenant_id = $2 AND starts_with(codigo, $1))"
	)
	for _, b := range []struct {
		svc       string
		consultas []string
	}{
		{"precios", []string{
			"DELETE FROM items_lista WHERE lista_id IN " + lista,
			"DELETE FROM lista_establecimientos WHERE lista_id IN " + lista,
			"DELETE FROM listas_precios WHERE tenant_id = $2 AND starts_with(nombre, $1)",
			"DELETE FROM promocion_establecimientos WHERE promocion_id IN " + promo,
			"DELETE FROM promociones WHERE tenant_id = $2 AND starts_with(nombre, $1)",
		}},
		{"catalogo", []string{
			"DELETE FROM producto_unidades WHERE producto_id IN " + prod,
			"DELETE FROM productos WHERE tenant_id = $2 AND starts_with(codigo, $1)",
			"DELETE FROM unidades_medida WHERE tenant_id = $2 AND starts_with(nombre, $1)",
			"DELETE FROM categorias WHERE tenant_id = $2 AND starts_with(nombre, $1)",
		}},
		{"organizacion", []string{"DELETE FROM establecimientos WHERE tenant_id = $2 AND starts_with(codigo, $1)"}},
	} {
		enB(t, b.svc, "owner", func(ctx context.Context, tx pgx.Tx) error {
			for _, q := range b.consultas {
				if _, err := tx.Exec(ctx, q, prefijo, kc.TenantB); err != nil {
					return fmt.Errorf("%s: %w", q, err)
				}
			}
			return nil
		})
	}
}

// asegurarEmpresaB deja en Organización la empresa B de la semilla, que solo
// existe en el IdP. Como la e2e de organizacion: rol _plataforma, el de orgctl.
func asegurarEmpresaB(t *testing.T) {
	t.Helper()
	c := conectar(t, "organizacion", "plataforma")
	defer func() { _ = c.Close(context.WithoutCancel(t.Context())) }()
	if _, err := c.Exec(t.Context(), `INSERT INTO empresas (id, ruc, razon_social, direccion_fiscal, ubigeo, estado)
	    VALUES ($1, '20999999992', 'Empresa B (semilla e2e)', 'Av. Prueba 1', '150101', 'ACTIVA')
	    ON CONFLICT (id) DO NOTHING`, kc.TenantB); err != nil {
		t.Fatal(err)
	}
}

// prepararB deja en B, por la API, el IGV vigente y el módulo PROMOCIONES
// encendido, y espera a que lleguen a la réplica de precios. No los quita al
// terminar: una tasa no se borra.
func prepararB(t *testing.T, a api) {
	t.Helper()
	const vigente = `SELECT EXISTS (SELECT 1 FROM %s WHERE codigo_tributo = 'IGV' AND predeterminada
	    AND porcentaje = 18 AND $1::date BETWEEN vigente_desde AND coalesce(vigente_hasta, 'infinity'))`
	hoy := time.Now().In(lima).Format(time.DateOnly)
	if !existe(t, "organizacion", fmt.Sprintf(vigente, "tasas_impuesto"), hoy) {
		a.crear(t, "/organizacion/tasas-impuesto", obj{
			"codigoTributo": "IGV", "nombre": "IGV 18 %", "porcentaje": "18.00", "vigenteDesde": hoy, "predeterminada": true,
		})
	}

	var version int
	modulos := map[string]bool{"INVENTARIO": false, "CAJA": false, "COMPRAS": false, "PROMOCIONES": false, "FACTURACION_ELECTRONICA": false}
	enB(t, "organizacion", "app", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT version_modulos FROM empresas WHERE id = $1", kc.TenantB).Scan(&version); err != nil {
			return err
		}
		filas, err := tx.Query(ctx, "SELECT modulo, habilitado FROM modulos_empresa")
		if err != nil {
			return err
		}
		var (
			m  string
			on bool
		)
		_, err = pgx.ForEachRow(filas, []any{&m, &on}, func() error { modulos[m] = on; return nil })
		return err
	})
	if !modulos["PROMOCIONES"] {
		a.pedir(t, http.MethodPut, "/organizacion/modulos", version, obj{
			"inventario": modulos["INVENTARIO"], "caja": modulos["CAJA"], "compras": modulos["COMPRAS"],
			"promociones": true, "facturacionElectronica": modulos["FACTURACION_ELECTRONICA"],
		}, http.StatusOK, nil)
	}
	esperar(t, "el IGV y el módulo PROMOCIONES de B en la réplica (task replicas -- -tenant "+kc.TenantB.String()+")", func() bool {
		return existe(t, "precios", fmt.Sprintf(vigente, "r_tasas"), hoy) &&
			existe(t, "precios", "SELECT coalesce((SELECT promociones_on FROM r_tenant), false)")
	})
}

// importes de una línea: los que deben coincidir entre el simulador y Cotizar.
type importes struct {
	Lista, Promocion, Descuento, Base, Tasa, Igv, Isc, Icbper, Total string
}

func TestE2E_Flujo(t *testing.T) {
	dominio := env(t, "SV_DOMINIO", "sisventas.localhost")
	a := api{base: "https://app." + dominio + "/api", c: clienteHTTP(t)}
	asegurarEmpresaB(t)
	limpiar(t)
	defer limpiar(t)

	// 1. Sin token no se pasa del borde. Login real (PKCE) del empresa-admin de B.
	a.pedir(t, http.MethodPost, "/precios/simular", 0, obj{}, http.StatusUnauthorized, nil)
	a.tok = kc.Nuevo(t, "https://auth."+dominio+"/realms/sisventas", a.c).Token(t, kc.AdminB)
	prepararB(t, a)

	// 2. Un producto gravado que se vende por caja y un establecimiento: almacén,
	// porque el último punto de venta no se puede dar de baja.
	sufijo := strings.ToUpper(uuid.NewString()[:8])
	marca := prefijo + sufijo
	est := a.crear(t, "/organizacion/establecimientos", obj{
		"nombre": "Tienda " + marca, "codigo": marca, "codigoSunat": fmt.Sprintf("%04d", 1000+rand.IntN(9000)),
		"esPuntoVenta": false, "esAlmacen": true, "direccion": "Jr. E2E 1", "ubigeo": "150101",
	})
	esperar(t, "el establecimiento en la réplica", func() bool {
		return existe(t, "precios", "SELECT EXISTS (SELECT 1 FROM r_establecimientos WHERE id = $1)", est)
	})
	cat := a.crear(t, "/catalogo/categorias", obj{"nombre": marca})
	und := a.crear(t, "/catalogo/unidades-medida", obj{"nombre": marca, "abreviatura": "P" + sufijo, "codigoSunat": "BX"})
	var prod struct {
		ID       string
		Unidades []struct{ ID string }
	}
	a.pedir(t, http.MethodPost, "/catalogo/productos", 0, obj{
		"codigo": marca, "nombre": "Papel " + marca, "categoriaId": cat, "afectacionIgv": "10",
		"unidades": []obj{{"unidadMedidaId": und, "factor": "1", "esBase": true}},
	}, http.StatusCreated, &prod)
	if len(prod.Unidades) != 1 {
		t.Fatalf("producto sin su unidad: %+v", prod)
	}

	// 3. La lista del establecimiento, con el precio sin IGV. La primera lista de
	// una empresa es la predeterminada, que no admite establecimientos (R458).
	hoy := time.Now().In(lima).Format(time.DateOnly)
	if !existe(t, "precios", "SELECT EXISTS (SELECT 1 FROM listas_precios WHERE predeterminada)") {
		a.crear(t, "/precios/listas", obj{"nombre": marca + " General", "vigenteDesde": hoy})
	}
	lista := a.crear(t, "/precios/listas", obj{"nombre": marca, "vigenteDesde": hoy, "establecimientoIds": []string{est}})
	var items struct{ Items []struct{ ID string } }
	a.pedir(t, http.MethodPut, "/precios/listas/"+lista+"/items", 0, obj{
		"items": []obj{{"productoId": prod.ID, "productoUnidadId": prod.Unidades[0].ID, "valor": "10"}},
	}, http.StatusOK, &items)

	// 4. Promoción de volumen: desde 10 cajas, 5 %.
	promo := a.crear(t, "/precios/promociones", obj{
		"nombre": marca, "tipo": "VOLUMEN", "regla": obj{"productoId": prod.ID, "cantidadMinimaBase": "10"},
		"beneficio":    obj{"tipo": "PORCENTAJE", "valor": "5"},
		"vigenteDesde": time.Now().Add(-time.Minute).UTC().Format(time.RFC3339),
		"vigenteHasta": time.Now().Add(time.Hour).UTC().Format(time.RFC3339), "todosEstablecimientos": false,
		"establecimientoIds": []string{est},
	})

	simular := func(cantidad string) importes {
		t.Helper()
		var s struct {
			ListaID, Descuento, Subtotal, TasaIgv, Igv, Isc, Icbper, Total string
			Promocion                                                      *struct{ ID string }
		}
		a.pedir(t, http.MethodPost, "/precios/simular", 0, obj{
			"productoId": prod.ID, "productoUnidadId": prod.Unidades[0].ID, "cantidad": cantidad, "establecimientoId": est,
		}, http.StatusOK, &s)
		i := importes{s.ListaID, "", s.Descuento, s.Subtotal, s.TasaIgv, s.Igv, s.Isc, s.Icbper, s.Total}
		if s.Promocion != nil {
			i.Promocion = s.Promocion.ID
		}
		return i
	}
	pedido := func(cantidad string) obj {
		return obj{"tenantId": kc.TenantB, "establecimientoId": est, "fecha": hoy, "rolesUsuario": []string{"vendedor"},
			"lineas": []obj{{"lineaId": "1", "productoId": prod.ID, "productoUnidadId": prod.Unidades[0].ID, "cantidad": cantidad}}}
	}
	linea := func(c cotizacion) importes {
		t.Helper()
		if len(c.Lineas) != 1 {
			t.Fatalf("Cotizar: %+v", c)
		}
		l := c.Lineas[0]
		return importes{l.ListaID, l.PromocionID, l.Descuento, l.BaseImponible, l.TasaIgv, l.Igv, l.Isc, l.Icbper, l.Total}
	}
	igual := func(que string, hay, quiero importes) {
		t.Helper()
		if hay != quiero {
			t.Errorf("%s = %+v, se esperaba %+v", que, hay, quiero)
		}
	}
	con := importes{lista, promo, "5.00", "95.00", "18.00", "17.10", "0.00", "0.00", "112.10"}
	bajo := importes{lista, "", "0.00", "90.00", "18.00", "16.20", "0.00", "0.00", "106.20"}
	sin := importes{lista, "", "0.00", "100.00", "18.00", "18.00", "0.00", "0.00", "118.00"}

	// 5. El simulador y la cotización de Ventas dan lo mismo: con 10 cajas hay
	// descuento; con 9, no. El aviso a la caché llega después de responder.
	esperar(t, "la promoción en la caché", func() bool { return simular("10").Promocion != "" })
	igual("simular 10", simular("10"), con)
	igual("simular 9", simular("9"), bajo)
	c := cotizar(t, pedido("10"), pedido("9"))
	igual("Cotizar 10", linea(c[0]), con)
	igual("Cotizar 9", linea(c[1]), bajo)
	if l, tot := c[0].Lineas[0], c[0].Totales; l.OrigenDescuento != "PROMOCION" || l.PrecioUnitario != "11.800000" ||
		tot.Gravado != "95.00" || tot.Igv != "17.10" || tot.Descuentos != "5.00" || tot.Total != "112.10" {
		t.Errorf("Cotizar 10 = %+v", c[0])
	}

	// 6. Pausada deja de aplicarse en los dos.
	a.pedir(t, http.MethodPost, "/precios/promociones/"+promo+"/pausar", 0, nil, http.StatusNoContent, nil)
	esperar(t, "la pausa en la caché", func() bool { return simular("10").Promocion == "" })
	igual("simular 10 en pausa", simular("10"), sin)
	igual("Cotizar 10 en pausa", linea(cotizar(t, pedido("10"))[0]), sin)

	// 7. El relay publicó todos los eventos en NATS.
	relay := conectar(t, "precios", "relay")
	defer func() { _ = relay.Close(context.WithoutCancel(t.Context())) }()
	quiero := map[string]int{"ListaPreciosActualizada": 1, "PrecioActualizado": 1, "PromocionPublicada": 1, "PromocionFinalizada": 1}
	hay := map[string]int{}
	esperar(t, "los eventos publicados", func() bool {
		filas, err := relay.Query(t.Context(), `SELECT split_part(tipo, '.', 4) FROM outbox
		    WHERE payload->>'subject' = ANY($1) AND publicado_en IS NOT NULL`, []string{lista, items.Items[0].ID, promo})
		if err != nil {
			t.Fatal(err)
		}
		tipos, err := pgx.CollectRows(filas, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		clear(hay)
		for _, x := range tipos {
			hay[x]++
		}
		return len(tipos) >= 4
	})
	if !maps.Equal(hay, quiero) {
		t.Errorf("eventos publicados = %v, se esperaba %v", hay, quiero)
	}

	// 8. Bajas: las réplicas quedan inactivas antes de borrar lo creado.
	bajas := []string{
		"/precios/listas/" + lista, "/catalogo/productos/" + prod.ID, "/catalogo/unidades-medida/" + und,
		"/catalogo/categorias/" + cat, "/organizacion/establecimientos/" + est,
	}
	for _, r := range bajas {
		a.pedir(t, http.MethodPost, r+"/desactivar", 0, nil, http.StatusNoContent, nil)
	}
	esperar(t, "la baja del producto en la réplica", func() bool {
		return existe(t, "precios", "SELECT EXISTS (SELECT 1 FROM r_productos WHERE id = $1 AND NOT activo)", prod.ID)
	})
}
