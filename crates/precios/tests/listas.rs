//! H-PRE-01 por HTTP, con PostgreSQL y un Catálogo falso: listas, ítems,
//! resolución del precio, CSV, eventos y `PreciosSnapshot`.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

mod comun;

use std::{collections::HashMap, sync::Arc};

use axum::{
    Router,
    body::{Body, to_bytes},
};
use comun::{
    aplicar, bd,
    catalogo::{CatalogoFalso, producto, remotos},
    evento, eventos, filas, vaciar_outbox,
};
use futures_util::future::join_all;
use http::{HeaderMap, Method, Request, StatusCode, header};
use precios::{
    listas::{Consulta, ErrorSnapshots, hoy, resolver, solicitar_snapshots},
    replicas::{Catalogo, Organizacion},
    servicio::rutas,
};
use rust_decimal::{Decimal, dec};
use serde_json::{Value, json};
use sqlx::PgPool;
use sv_plataforma::{
    auth::Verificador,
    datos::TxTenant,
    tenant::TenantId,
    testkit::{Bateria, Bd, IdpFalso, Resultado, TENANT_A, TENANT_B, llamada_http},
};
use time::{Date, Duration as Dias, macros::date};
use tower::ServiceExt as _;
use uuid::{Uuid, uuid};

// Datos de los ejemplos del contrato.
const PAPEL: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0001");
const PAQUETE: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0101");
const CAJA: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0102");
const CERVEZA: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0002");
const BOTELLA: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0201");
const PRINCIPAL: Uuid = uuid!("01938f00-0000-7000-8000-0000000a0000");
const NORTE: Uuid = uuid!("01938f00-0000-7000-8000-0000000a0001");

struct App {
    rutas: Router,
    pool: PgPool,
    idp: IdpFalso,
    catalogo: CatalogoFalso,
    _bd: Bd,
}

struct R {
    estado: StatusCode,
    cabeceras: HeaderMap,
    v: Value,
    texto: String,
}

/// Servicio con las réplicas de los ejemplos en las dos empresas.
async fn app() -> App {
    let catalogo = CatalogoFalso::default();
    let url = catalogo.iniciar().await;
    app_con(catalogo, &url).await
}

async fn app_con(catalogo: CatalogoFalso, url: &str) -> App {
    let (bd, idp) = (bd().await, IdpFalso::iniciar().await);
    let pool = bd.pool_app().await;
    for t in [TENANT_A, TENANT_B] {
        let e = evento("catalogo/ejemplos/CatalogoSnapshot", t, |_| {});
        aplicar(&pool, &Catalogo, &e).await;
        let e = evento("organizacion/ejemplos/OrganizacionSnapshot", t, |_| {});
        aplicar(&pool, &Organizacion, &e).await;
    }
    let v = Verificador::nuevo(idp.config(precios::politica().unwrap()))
        .await
        .unwrap();
    App {
        rutas: rutas(&pool, v, Arc::new(remotos(url).await), vec![]),
        pool,
        idp,
        catalogo,
        _bd: bd,
    }
}

impl App {
    async fn pedir(
        &self,
        t: Uuid,
        m: &str,
        ruta: &str,
        cabeceras: &[(&str, &str)],
        cuerpo: Option<Value>,
    ) -> R {
        let token = self.idp.firmar(&self.idp.usuario(t, &["empresa-admin"]));
        let mut r = Request::builder()
            .method(m)
            .uri(format!("/api/precios{ruta}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"));
        for (k, v) in cabeceras {
            r = r.header(*k, *v);
        }
        let cuerpo = cuerpo.map_or_else(Body::empty, |v| Body::from(v.to_string()));
        let r = self
            .rutas
            .clone()
            .oneshot(r.body(cuerpo).unwrap())
            .await
            .unwrap();
        let (estado, cabeceras) = (r.status(), r.headers().clone());
        let texto = to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec();
        let texto = String::from_utf8(texto).unwrap();
        R {
            estado,
            cabeceras,
            v: serde_json::from_str(&texto).unwrap_or_default(),
            texto,
        }
    }

    async fn alta(&self, t: Uuid, d: Value) -> R {
        let k = Uuid::now_v7().to_string();
        self.pedir(t, "POST", "/listas", &[("idempotency-key", &k)], Some(d))
            .await
    }

    /// Crea la lista y devuelve su id.
    async fn lista(&self, t: Uuid, d: Value) -> String {
        let r = self.alta(t, d).await;
        assert_eq!(r.estado, StatusCode::CREATED, "{}", r.texto);
        r.v["id"].as_str().unwrap().to_owned()
    }

    async fn put(&self, id: &str, version: i32, d: Value) -> R {
        let v = format!("\"{version}\"");
        let ruta = format!("/listas/{id}");
        self.pedir(TENANT_A, "PUT", &ruta, &[("if-match", &v)], Some(d))
            .await
    }

    async fn accion(&self, id: &str, accion: &str) -> R {
        let ruta = format!("/listas/{id}/{accion}");
        self.pedir(TENANT_A, "POST", &ruta, &[], None).await
    }

    async fn items(&self, id: &str, items: &[(Uuid, Uuid, &str)]) -> R {
        let items: Vec<Value> = items
            .iter()
            .map(|(p, u, v)| json!({"productoId": p, "productoUnidadId": u, "valor": v}))
            .collect();
        let ruta = format!("/listas/{id}/items");
        self.pedir(TENANT_A, "PUT", &ruta, &[], Some(json!({"items": items})))
            .await
    }

    async fn poner(&self, id: &str, items: &[(Uuid, Uuid, &str)]) {
        let r = self.items(id, items).await;
        assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
    }

    async fn listas(&self) -> Vec<Value> {
        filas(&self.pool, TENANT_A, "listas_precios", "id").await
    }

    /// Precio de la unidad con ese factor y la lista de donde sale.
    async fn precio(
        &self,
        c: Consulta,
        unidad: Uuid,
        factor: Decimal,
    ) -> Option<(Decimal, String)> {
        let mut tx = TxTenant::iniciar(&self.pool, tenant(TENANT_A))
            .await
            .unwrap();
        let mut r = resolver(&mut tx, c, &[unidad]).await.unwrap();
        r.remove(&unidad)
            .map(|p| (p.precio(factor).unwrap(), p.lista_id))
    }
}

fn tenant(t: Uuid) -> TenantId {
    TenantId::try_from(t).unwrap()
}

fn datos(nombre: &str, otros: Value) -> Value {
    let mut v = json!({"nombre": nombre, "vigenteDesde": "2026-01-01"});
    for (k, x) in otros.as_object().unwrap() {
        v[k] = x.clone();
    }
    v
}

/// Campos con error de un 422.
fn campos(r: &R) -> Vec<String> {
    assert_eq!(r.estado, StatusCode::UNPROCESSABLE_ENTITY, "{}", r.texto);
    assert_eq!(r.v["title"], "Datos inválidos");
    let e = r.v["errors"].as_object().unwrap();
    assert!(e.values().all(|m| m[0].is_string()));
    e.keys().cloned().collect()
}

#[tokio::test]
async fn alta_de_listas() {
    let a = app().await;
    let k = [("idempotency-key", "alta-1")];
    let d = datos("  General ", json!({}));
    let r = a
        .pedir(TENANT_A, "POST", "/listas", &k, Some(d.clone()))
        .await;
    assert_eq!(r.estado, StatusCode::CREATED, "{}", r.texto);
    let id = r.v["id"].as_str().unwrap().to_owned();
    // Valores por defecto; la primera es la predeterminada (PRE-R1).
    let general = json!({
        "id": id, "nombre": "General", "moneda": "PEN", "incluyeImpuesto": false, "derivarPorFactor": false,
        "redondeoDerivado": "TRUNCAR_2", "vigenteDesde": "2026-01-01", "vigenteHasta": null,
        "establecimientoIds": [], "predeterminada": true, "activo": true, "version": 1,
    });
    assert_eq!(r.v, general);
    assert_eq!(r.cabeceras[header::ETAG], "\"1\"");
    assert_eq!(
        r.cabeceras[header::LOCATION],
        format!("/api/precios/listas/{id}")
    );

    // El reintento repite la respuesta: ni otra lista ni otro evento.
    let r2 = a.pedir(TENANT_A, "POST", "/listas", &k, Some(d)).await;
    assert_eq!((r2.estado, r2.v), (r.estado, r.v));
    assert_eq!(r2.cabeceras["idempotent-replayed"], "true");
    let otra = Some(datos("Otra", json!({})));
    let r = a.pedir(TENANT_A, "POST", "/listas", &k, otra.clone()).await;
    assert_eq!(r.estado, StatusCode::UNPROCESSABLE_ENTITY);
    let r = a.pedir(TENANT_A, "POST", "/listas", &[], otra).await;
    assert_eq!(r.estado, StatusCode::BAD_REQUEST);

    let r = a
        .alta(
            TENANT_A,
            datos(
                "Norte",
                json!({"moneda": "PEN", "incluyeImpuesto": true, "derivarPorFactor": true, "redondeoDerivado": "HALF_UP_2",
                       "vigenteHasta": "2026-12-31", "establecimientoIds": [NORTE]}),
            ),
        )
        .await;
    assert_eq!(r.v["predeterminada"], false);
    assert_eq!(r.v["establecimientoIds"], json!([NORTE]));
    assert_eq!(r.v["vigenteHasta"], "2026-12-31");
    // El evento lleva lo mismo que la respuesta.
    let e = eventos(&a.pool, TENANT_A).await;
    let espera = [general, r.v].map(|d| ("ListaPreciosActualizada".to_owned(), d));
    assert_eq!(e, espera);
    assert!(a.listas().await[0]["creado_por"].is_string());
}

#[tokio::test]
async fn datos_invalidos_de_una_lista() {
    let a = app().await;
    // La primera es la predeterminada: ni vence ni es de un establecimiento.
    let r = a
        .alta(
            TENANT_A,
            datos(
                "G",
                json!({"vigenteHasta": "2027-01-01", "establecimientoIds": [NORTE]}),
            ),
        )
        .await;
    assert_eq!(campos(&r), ["establecimientoIds", "vigenteHasta"]);
    a.lista(TENANT_A, datos("General", json!({}))).await;
    for (d, espera) in [
        (json!({"vigenteDesde": "2026-01-01"}), vec!["nombre"]),
        (json!({"nombre": "X"}), vec!["vigenteDesde"]),
        (
            datos("X", json!({"empresaId": TENANT_B})),
            vec!["empresaId"],
        ),
        (
            datos("X", json!({"vigenteDesde": "2026-13-01"})),
            vec!["vigenteDesde"],
        ),
        (
            datos("X", json!({"establecimientoIds": ["x"]})),
            vec!["establecimientoIds[0]"],
        ),
        (datos("  ", json!({})), vec!["nombre"]),
        (datos("gENERAL", json!({})), vec!["nombre"]),
        (datos(&"ñ".repeat(151), json!({})), vec!["nombre"]),
        (datos("a\u{0}b", json!({})), vec!["nombre"]),
        (
            datos(
                "X",
                json!({"moneda": "USD", "redondeoDerivado": "OTRO", "vigenteHasta": "2025-12-31"}),
            ),
            vec!["moneda", "redondeoDerivado", "vigenteHasta"],
        ),
        (
            datos("X", json!({"establecimientoIds": [NORTE, NORTE]})),
            vec!["establecimientoIds"],
        ),
        (
            datos("X", json!({"establecimientoIds": [Uuid::now_v7()]})),
            vec!["establecimientoIds"],
        ),
    ] {
        let r = a.alta(TENANT_A, d.clone()).await;
        assert_eq!(campos(&r), espera, "{d}");
    }
    a.lista(TENANT_A, datos(&"ñ".repeat(150), json!({}))).await;
    let r = a.alta(TENANT_A, json!([])).await;
    assert_eq!(r.estado, StatusCode::BAD_REQUEST);
    assert_eq!(a.listas().await.len(), 2);
}

#[tokio::test]
async fn modificar_una_lista() {
    let a = app().await;
    let general = a.lista(TENANT_A, datos("General", json!({}))).await;
    let id = a
        .lista(
            TENANT_A,
            datos("Norte", json!({"establecimientoIds": [NORTE]})),
        )
        .await;
    vaciar_outbox(&a.pool, TENANT_A).await;

    let ruta = format!("/listas/{id}");
    let d = datos(
        "Norte 2",
        json!({"establecimientoIds": [NORTE], "derivarPorFactor": true}),
    );
    for h in [&[][..], &[("if-match", "1")], &[("if-match", "*")]] {
        let r = a.pedir(TENANT_A, "PUT", &ruta, h, Some(d.clone())).await;
        assert_eq!(r.estado, StatusCode::BAD_REQUEST);
    }
    assert_eq!(
        a.put(&id, 2, d.clone()).await.estado,
        StatusCode::PRECONDITION_FAILED
    );
    for id in [Uuid::now_v7().to_string(), "x".into()] {
        assert_eq!(a.put(&id, 1, d.clone()).await.estado, StatusCode::NOT_FOUND);
    }
    let r = a.put(&id, 1, d.clone()).await;
    assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
    assert_eq!(
        (&r.v["nombre"], &r.v["version"]),
        (&json!("Norte 2"), &json!(2))
    );
    assert_eq!(r.cabeceras[header::ETAG], "\"2\"");
    let e = eventos(&a.pool, TENANT_A).await;
    assert_eq!(e, [("ListaPreciosActualizada".to_owned(), r.v)]);

    // Un establecimiento ya asignado se conserva aunque luego se desactive.
    let baja = evento(
        "organizacion/ejemplos/EstablecimientoActualizado",
        TENANT_A,
        |v| {
            v["data"]["activo"] = false.into();
            v["data"]["version"] = 9.into();
            v["aggregateversion"] = 9.into();
        },
    );
    aplicar(&a.pool, &Organizacion, &baja).await;
    assert_eq!(a.put(&id, 2, d.clone()).await.estado, StatusCode::OK);
    let r = a
        .alta(
            TENANT_A,
            datos("Otra", json!({"establecimientoIds": [NORTE]})),
        )
        .await;
    assert_eq!(campos(&r), ["establecimientoIds"]);

    // Con precios, la base no cambia; sin ellos, sí.
    let r = a.items(&id, &[(PAPEL, PAQUETE, "10")]).await;
    let item = r.v["items"][0]["id"].as_str().unwrap().to_owned();
    let mut con_igv = d;
    con_igv["incluyeImpuesto"] = true.into();
    assert_eq!(
        campos(&a.put(&id, 3, con_igv.clone()).await),
        ["incluyeImpuesto"]
    );
    let r = a
        .pedir(
            TENANT_A,
            "DELETE",
            &format!("/listas/{id}/items/{item}"),
            &[],
            None,
        )
        .await;
    assert_eq!(r.estado, StatusCode::NO_CONTENT);
    assert_eq!(a.put(&id, 3, con_igv).await.estado, StatusCode::OK);

    // La predeterminada rige siempre y en todos los establecimientos.
    let futura = (hoy() + Dias::days(1)).to_string();
    let r = a
        .put(
            &general,
            1,
            datos("General", json!({"vigenteDesde": futura, "vigenteHasta": "2099-01-01", "establecimientoIds": [PRINCIPAL]})),
        )
        .await;
    assert_eq!(
        campos(&r),
        ["establecimientoIds", "vigenteDesde", "vigenteHasta"]
    );
    let r = a
        .put(
            &general,
            1,
            datos("General", json!({"vigenteDesde": hoy().to_string()})),
        )
        .await;
    assert_eq!(r.estado, StatusCode::OK);
}

#[tokio::test]
async fn siempre_una_predeterminada() {
    let a = app().await;
    let general = a.lista(TENANT_A, datos("General", json!({}))).await;
    let mayor = a.lista(TENANT_A, datos("Mayorista", json!({}))).await;
    assert_eq!(campos(&a.accion(&general, "desactivar").await), ["activo"]);
    assert_eq!(
        a.accion(&mayor, "desactivar").await.estado,
        StatusCode::NO_CONTENT
    );
    assert_eq!(campos(&a.accion(&mayor, "predeterminar").await), ["activo"]);
    assert_eq!(
        a.accion(&mayor, "activar").await.estado,
        StatusCode::NO_CONTENT
    );
    vaciar_outbox(&a.pool, TENANT_A).await;
    // Repetir una acción no publica ni cambia la versión.
    for (id, accion) in [(&mayor, "activar"), (&general, "predeterminar")] {
        assert_eq!(a.accion(id, accion).await.estado, StatusCode::NO_CONTENT);
    }
    assert!(eventos(&a.pool, TENANT_A).await.is_empty());
    assert_eq!(
        a.accion(&mayor, "predeterminar").await.estado,
        StatusCode::NO_CONTENT
    );
    let e: Vec<_> = eventos(&a.pool, TENANT_A)
        .await
        .into_iter()
        .map(|(_, d)| {
            (
                d["id"].clone(),
                d["predeterminada"].clone(),
                d["version"].clone(),
            )
        })
        .collect();
    assert_eq!(
        e,
        [
            (json!(general), json!(false), json!(2)),
            (json!(mayor), json!(true), json!(4)),
        ]
    );
    // Una que vence, aún no rige o es de un establecimiento no puede serlo.
    let limitada = a
        .lista(
            TENANT_A,
            datos("Campaña", json!({"vigenteDesde": "2090-01-01", "vigenteHasta": "2090-01-31", "establecimientoIds": [NORTE]})),
        )
        .await;
    assert_eq!(
        campos(&a.accion(&limitada, "predeterminar").await),
        ["establecimientoIds", "vigenteDesde", "vigenteHasta"]
    );
    for accion in ["predeterminar", "activar", "desactivar"] {
        let r = a.accion(&Uuid::now_v7().to_string(), accion).await;
        assert_eq!(r.estado, StatusCode::NOT_FOUND);
    }
}

/// Altas y cambios simultáneos dejan exactamente una predeterminada.
#[tokio::test]
async fn predeterminada_en_concurrencia() {
    let a = app().await;
    let ids = join_all((0..8).map(|n| a.lista(TENANT_A, datos(&format!("L{n}"), json!({}))))).await;
    let rs = join_all(ids.iter().map(|id| a.accion(id, "predeterminar"))).await;
    assert!(rs.iter().all(|r| r.estado == StatusCode::NO_CONTENT));
    let n = a
        .listas()
        .await
        .iter()
        .filter(|l| l["predeterminada"] == true)
        .count();
    assert_eq!(n, 1);
    // Dos altas a la vez para el mismo establecimiento: solo una entra.
    let rs = join_all((0..4).map(|n| {
        a.alta(
            TENANT_A,
            datos(&format!("N{n}"), json!({"establecimientoIds": [NORTE]})),
        )
    }))
    .await;
    let creadas = rs
        .iter()
        .filter(|r| r.estado == StatusCode::CREATED)
        .count();
    assert_eq!(creadas, 1);
}

#[tokio::test]
async fn una_lista_por_establecimiento_y_fecha() {
    let a = app().await;
    a.lista(TENANT_A, datos("General", json!({}))).await;
    let con = |desde: &str, hasta: Option<&str>, e: &[Uuid]| json!({"vigenteDesde": desde, "vigenteHasta": hasta, "establecimientoIds": e});
    let enero = datos("Enero", con("2026-01-01", Some("2026-01-31"), &[NORTE]));
    let id = a.lista(TENANT_A, enero.clone()).await;
    for (n, (d, choca)) in [
        (con("2026-01-31", None, &[NORTE]), true),
        (con("2025-01-01", None, &[PRINCIPAL, NORTE]), true),
        (con("2025-01-01", Some("2026-01-01"), &[NORTE]), true),
        (con("2025-01-01", Some("2025-12-31"), &[NORTE]), false),
        (con("2026-01-10", None, &[PRINCIPAL]), false),
        (con("2026-01-10", None, &[]), false),
        (con("2026-02-01", None, &[NORTE]), false),
    ]
    .into_iter()
    .enumerate()
    {
        let r = a.alta(TENANT_A, datos(&format!("L{n}"), d.clone())).await;
        if choca {
            assert_eq!(campos(&r), ["establecimientoIds"], "{d}");
            assert!(
                r.texto.contains("Almacén Norte ya tiene la lista «Enero»"),
                "{}",
                r.texto
            );
        } else {
            assert_eq!(r.estado, StatusCode::CREATED, "{d}: {}", r.texto);
        }
    }
    // También al ampliar la vigencia y al reactivar.
    let mut larga = enero.clone();
    larga["vigenteHasta"] = Value::Null;
    assert_eq!(
        campos(&a.put(&id, 1, larga.clone()).await),
        ["establecimientoIds"]
    );
    a.accion(&id, "desactivar").await;
    assert_eq!(a.put(&id, 2, larga).await.estado, StatusCode::OK);
    assert_eq!(
        campos(&a.accion(&id, "activar").await),
        ["establecimientoIds"]
    );
    assert_eq!(a.put(&id, 3, enero).await.estado, StatusCode::OK);
    assert_eq!(
        a.accion(&id, "activar").await.estado,
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn guardar_y_quitar_items() {
    let a = app().await;
    let id = a
        .lista(TENANT_A, datos("General", json!({"incluyeImpuesto": true})))
        .await;
    vaciar_outbox(&a.pool, TENANT_A).await;
    let r = a
        .items(
            &id,
            &[
                (PAPEL, CAJA, "118.50"),
                (CERVEZA, BOTELLA, "0"),
                (PAPEL, PAQUETE, "12.000001"),
            ],
        )
        .await;
    assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
    let items = r.v["items"].as_array().unwrap();
    // En el orden de la petición.
    let vistos: Vec<_> = items
        .iter()
        .map(|i| {
            (
                i["productoUnidadId"].clone(),
                i["valor"].clone(),
                i["version"].clone(),
            )
        })
        .collect();
    assert_eq!(
        vistos,
        [
            (json!(CAJA), json!("118.5"), json!(1)),
            (json!(BOTELLA), json!("0"), json!(1)),
            (json!(PAQUETE), json!("12.000001"), json!(1)),
        ]
    );
    assert_eq!(eventos(&a.pool, TENANT_A).await.len(), 3);
    vaciar_outbox(&a.pool, TENANT_A).await;

    // Solo cambia, y se publica, lo que tiene otro valor (PRE-R2).
    let r = a
        .items(&id, &[(PAPEL, CAJA, "118.5"), (CERVEZA, BOTELLA, "9.9")])
        .await;
    assert_eq!(r.v["items"][0], items[0]);
    assert_eq!(
        (&r.v["items"][1]["id"], &r.v["items"][1]["version"]),
        (&items[1]["id"], &json!(2))
    );
    let botella = |valor: Value, version: i32| {
        let d = json!({"listaId": id, "productoId": CERVEZA, "productoUnidadId": BOTELLA, "valor": valor,
                       "incluyeImpuesto": true, "version": version});
        ("PrecioActualizado".to_owned(), d)
    };
    assert_eq!(eventos(&a.pool, TENANT_A).await, [botella(json!("9.9"), 2)]);

    // Quitar y volver a poner: el mismo ítem y la versión sigue subiendo.
    let ruta = format!("/listas/{id}/items/{}", items[1]["id"].as_str().unwrap());
    let r = a.pedir(TENANT_A, "DELETE", &ruta, &[], None).await;
    assert_eq!(r.estado, StatusCode::NO_CONTENT);
    let r = a.pedir(TENANT_A, "DELETE", &ruta, &[], None).await;
    assert_eq!(r.estado, StatusCode::NOT_FOUND);
    let r = a.items(&id, &[(CERVEZA, BOTELLA, "9.9")]).await;
    assert_eq!(
        (&r.v["items"][0]["id"], &r.v["items"][0]["version"]),
        (&items[1]["id"], &json!(4))
    );
    let e = eventos(&a.pool, TENANT_A).await;
    assert_eq!(e[1..], [botella(Value::Null, 3), botella(json!("9.9"), 4)]);
    // Todo estaba en la réplica: no hizo falta Catálogo.
    assert!(a.catalogo.pedidos.lock().unwrap().is_empty());
}

#[tokio::test]
async fn items_invalidos() {
    let a = app().await;
    let id = a.lista(TENANT_A, datos("General", json!({}))).await;
    // Cerveza inactiva y paquete dado de baja.
    let e = evento("catalogo/ejemplos/CatalogoSnapshot", TENANT_A, |v| {
        let p = v["data"]["productos"].as_array_mut().unwrap();
        p[0]["version"] = 10.into();
        p[0]["unidades"][1]["activo"] = false.into();
        p[1]["version"] = 10.into();
        p[1]["activo"] = false.into();
    });
    aplicar(&a.pool, &Catalogo, &e).await;
    let otro = Uuid::now_v7();
    let casos = [
        (
            vec![(PAPEL, PAQUETE, "1"), (PAPEL, PAQUETE, "2")],
            "items[1].productoUnidadId",
        ),
        (vec![(PAPEL, PAQUETE, "-1")], "items[0].valor"),
        (vec![(PAPEL, PAQUETE, "1.0000001")], "items[0].valor"),
        (
            vec![(PAPEL, PAQUETE, "1"), (CERVEZA, BOTELLA, "1")],
            "items[1].productoId",
        ),
        (vec![(PAPEL, CAJA, "1")], "items[0].productoUnidadId"),
        (vec![(PAPEL, BOTELLA, "1")], "items[0].productoUnidadId"),
        // Tampoco existen en Catálogo.
        (vec![(otro, Uuid::now_v7(), "1")], "items[0].productoId"),
        (
            vec![(PAPEL, Uuid::now_v7(), "1")],
            "items[0].productoUnidadId",
        ),
        (vec![], "items"),
        (vec![(PAPEL, PAQUETE, "1"); 1001], "items"),
    ];
    for (items, campo) in casos {
        assert_eq!(campos(&a.items(&id, &items).await), [campo]);
    }
    let r = a
        .pedir(
            TENANT_A,
            "PUT",
            &format!("/listas/{id}/items"),
            &[],
            Some(json!({"items": [{"productoId": PAPEL}]})),
        )
        .await;
    assert_eq!(campos(&r), ["items[0].productoUnidadId"]);
    let grande = json!({"items": [], "x": "x".repeat(1 << 20)});
    let r = a
        .pedir(
            TENANT_A,
            "PUT",
            &format!("/listas/{id}/items"),
            &[],
            Some(grande),
        )
        .await;
    assert_eq!(r.estado, StatusCode::PAYLOAD_TOO_LARGE);
    let r = a.items(&otro.to_string(), &[(PAPEL, PAQUETE, "1")]).await;
    assert_eq!(r.estado, StatusCode::NOT_FOUND);
    // Todo o nada.
    assert!(
        filas(&a.pool, TENANT_A, "items_lista", "id")
            .await
            .is_empty()
    );
}

/// Un producto recién creado, que no llegó por eventos, recibe precio.
#[tokio::test]
async fn producto_que_aun_no_llego_a_la_replica() {
    let a = app().await;
    let id = a
        .lista(
            TENANT_A,
            datos("General", json!({"derivarPorFactor": true})),
        )
        .await;
    let [p, base, caja, ajeno] = [(); 4].map(|()| Uuid::now_v7());
    a.catalogo.productos.lock().unwrap().extend([
        (TENANT_A, producto(p, base, caja, "6")),
        (
            TENANT_B,
            producto(ajeno, Uuid::now_v7(), Uuid::now_v7(), "6"),
        ),
    ]);
    a.poner(&id, &[(p, base, "7.6"), (PAPEL, PAQUETE, "1")])
        .await;
    {
        let pedidos = a.catalogo.pedidos.lock().unwrap();
        assert_eq!(pedidos.len(), 1);
        assert_eq!(pedidos[0].tenant_id, TENANT_A.to_string());
        assert_eq!(pedidos[0].ids, [p.to_string()]);
    }
    // Quedó en la réplica, completo y con su versión: el evento atrasado no la pisa.
    let r = filas(&a.pool, TENANT_A, "r_productos", "version DESC").await;
    assert_eq!((&r[0]["id"], &r[0]["version"]), (&json!(p), &json!(5)));
    assert_eq!(r[0]["isc"], json!({"sistema": "02", "monto": "2.25"}));
    let atrasado = evento("catalogo/ejemplos/ProductoRegistrado", TENANT_A, |v| {
        v["data"]["id"] = json!(p);
        v["data"]["nombre"] = "Viejo".into();
        v["data"]["version"] = 1.into();
    });
    aplicar(&a.pool, &Catalogo, &atrasado).await;
    let r = filas(&a.pool, TENANT_A, "r_productos", "version DESC").await;
    assert_eq!(r[0]["nombre"], "Recién creado");
    // Y su caja se deriva.
    let c = Consulta {
        establecimiento: None,
        fecha: hoy(),
        lista: None,
    };
    assert_eq!(
        a.precio(c, caja, dec!(6)).await,
        Some((dec!(45.60), id.clone()))
    );
    // Uno de otra empresa no existe.
    let r = a.items(&id, &[(ajeno, Uuid::now_v7(), "1")]).await;
    assert_eq!(campos(&r), ["items[0].productoId"]);
}

#[tokio::test]
async fn catalogo_caido() {
    let a = app_con(CatalogoFalso::default(), "http://127.0.0.1:1").await;
    let id = a.lista(TENANT_A, datos("General", json!({}))).await;
    a.poner(&id, &[(PAPEL, PAQUETE, "1")]).await;
    let r = a
        .items(
            &id,
            &[(PAPEL, CAJA, "1"), (Uuid::now_v7(), Uuid::now_v7(), "1")],
        )
        .await;
    assert_eq!(r.estado, StatusCode::SERVICE_UNAVAILABLE);
    assert!(!r.texto.contains("127.0.0.1"), "{}", r.texto);
    assert_eq!(filas(&a.pool, TENANT_A, "items_lista", "id").await.len(), 1);
}

/// Orden de H-PRE-01: propio del establecimiento, propio de la predeterminada,
/// derivado del establecimiento y derivado de la predeterminada.
#[tokio::test]
async fn que_precio_rige() {
    const DIA: Date = date!(2026 - 06 - 15);
    let a = app().await;
    let deriva = |x: Value| {
        let mut v = json!({"derivarPorFactor": true});
        v.as_object_mut()
            .unwrap()
            .extend(x.as_object().unwrap().clone());
        v
    };
    let general = a.lista(TENANT_A, datos("General", deriva(json!({})))).await;
    let norte = a
        .lista(
            TENANT_A,
            datos("Norte", deriva(json!({"redondeoDerivado": "HALF_UP_2", "vigenteDesde": "2026-06-01",
                                         "vigenteHasta": "2026-06-30", "establecimientoIds": [NORTE]}))),
        )
        .await;
    let suelta = a.lista(TENANT_A, datos("Mayorista", json!({}))).await;
    let en = |e: Option<Uuid>, fecha| Consulta {
        establecimiento: e,
        fecha,
        lista: None,
    };
    let (n, p) = (en(Some(NORTE), DIA), en(Some(PRINCIPAL), DIA));
    let caja = async |c| a.precio(c, CAJA, dec!(10)).await;

    assert_eq!(caja(n).await, None, "sin precio");
    a.poner(&general, &[(PAPEL, PAQUETE, "1.0199")]).await;
    assert_eq!(
        caja(n).await,
        Some((dec!(10.19), general.clone())),
        "derivado de la predeterminada"
    );
    a.poner(&norte, &[(PAPEL, PAQUETE, "2.0156")]).await;
    assert_eq!(
        caja(n).await,
        Some((dec!(20.16), norte.clone())),
        "derivado del establecimiento"
    );
    assert_eq!(
        caja(p).await,
        Some((dec!(10.19), general.clone())),
        "otro establecimiento"
    );
    a.poner(&general, &[(PAPEL, CAJA, "9.5")]).await;
    assert_eq!(
        caja(n).await,
        Some((dec!(9.5), general.clone())),
        "propio de la predeterminada"
    );
    a.poner(&norte, &[(PAPEL, CAJA, "19")]).await;
    assert_eq!(
        caja(n).await,
        Some((dec!(19), norte.clone())),
        "propio del establecimiento"
    );
    assert_eq!(
        caja(en(None, DIA)).await,
        Some((dec!(9.5), general.clone()))
    );
    // Vigencia inclusiva.
    for (fecha, lista) in [
        (date!(2026 - 05 - 31), &general),
        (date!(2026 - 06 - 01), &norte),
        (date!(2026 - 06 - 30), &norte),
        (date!(2026 - 07 - 01), &general),
    ] {
        assert_eq!(
            caja(en(Some(NORTE), fecha)).await.unwrap().1,
            *lista,
            "{fecha}"
        );
    }
    assert_eq!(
        caja(en(Some(NORTE), date!(2025 - 12 - 31))).await,
        None,
        "ninguna vigente"
    );

    // Una lista sin asignar solo rige si se pide, y sin recurrir a la predeterminada.
    let pedida = |l: &str, e| Consulta {
        lista: Some(l.parse().unwrap()),
        ..en(e, DIA)
    };
    a.poner(&suelta, &[(PAPEL, PAQUETE, "5")]).await;
    assert_eq!(caja(n).await.unwrap().1, norte);
    let paquete = a
        .precio(pedida(&suelta, Some(NORTE)), PAQUETE, dec!(1))
        .await;
    assert_eq!(paquete, Some((dec!(5), suelta.clone())));
    assert_eq!(
        caja(pedida(&suelta, Some(NORTE))).await,
        None,
        "no deriva ni recurre a otra"
    );
    assert_eq!(caja(pedida(&norte, Some(NORTE))).await.unwrap().1, norte);
    assert_eq!(
        caja(pedida(&norte, Some(PRINCIPAL))).await,
        None,
        "no disponible ahí"
    );
    assert_eq!(caja(pedida(&norte, None)).await, None);
    a.accion(&norte, "desactivar").await;
    assert_eq!(caja(n).await.unwrap().1, general, "inactiva");
    assert_eq!(caja(pedida(&norte, Some(NORTE))).await, None);

    // Por lote, con la constancia de lista y versión (PRE-R7).
    let mut tx = TxTenant::iniciar(&a.pool, tenant(TENANT_A)).await.unwrap();
    let r: HashMap<_, _> = resolver(&mut tx, p, &[PAQUETE, CAJA, BOTELLA])
        .await
        .unwrap();
    assert_eq!(r.len(), 2);
    assert_eq!(
        (r[&CAJA].lista_version, r[&CAJA].incluye_impuesto),
        (1, false)
    );
    let mut tx = TxTenant::iniciar(&a.pool, tenant(TENANT_B)).await.unwrap();
    assert!(
        resolver(&mut tx, p, &[PAQUETE]).await.unwrap().is_empty(),
        "otra empresa"
    );
}

/// Escenario 3 de T1 (candidato 25): 7.6 × 6 truncado = 45.60 (R262).
#[tokio::test]
async fn unidad_sin_precio_propio_se_deriva() {
    let a = app().await;
    let [p, base, caja] = [(); 3].map(|()| Uuid::now_v7());
    a.catalogo
        .productos
        .lock()
        .unwrap()
        .push((TENANT_A, producto(p, base, caja, "6")));
    let d = datos(
        "General",
        json!({"incluyeImpuesto": true, "derivarPorFactor": true, "redondeoDerivado": "TRUNCAR_2"}),
    );
    let id = a.lista(TENANT_A, d.clone()).await;
    a.poner(&id, &[(p, base, "7.6")]).await;
    let c = Consulta {
        establecimiento: Some(PRINCIPAL),
        fecha: hoy(),
        lista: None,
    };
    assert_eq!(
        a.precio(c, caja, dec!(6)).await,
        Some((dec!(45.60), id.clone()))
    );
    // Con precio propio (producto 18 del escenario) se usa tal cual.
    a.poner(&id, &[(p, caja, "66")]).await;
    assert_eq!(a.precio(c, caja, dec!(6)).await.unwrap().0, dec!(66));
    // Al quitarlo vuelve a derivarse; sin la opción, no tiene precio.
    let item = filas(&a.pool, TENANT_A, "items_lista", "valor DESC").await[0]["id"].clone();
    let ruta = format!("/listas/{id}/items/{}", item.as_str().unwrap());
    a.pedir(TENANT_A, "DELETE", &ruta, &[], None).await;
    assert_eq!(a.precio(c, caja, dec!(6)).await.unwrap().0, dec!(45.60));
    let mut sin = d;
    sin["derivarPorFactor"] = false.into();
    assert_eq!(a.put(&id, 1, sin).await.estado, StatusCode::OK);
    assert_eq!(a.precio(c, caja, dec!(6)).await, None);
}

#[tokio::test]
async fn exportacion_csv() {
    let a = app().await;
    let id = a
        .lista(TENANT_A, datos("General", json!({"incluyeImpuesto": true})))
        .await;
    let e = evento("catalogo/ejemplos/ProductoActualizado", TENANT_A, |v| {
        v["data"]["id"] = json!(CERVEZA);
        v["data"]["codigo"] = "=CMD".into();
        v["data"]["nombre"] = "Cerveza \"Ñ\", 620 ml".into();
        v["data"]["version"] = 50.into();
        let mut u = v["data"]["unidades"][0].clone();
        u["id"] = json!(BOTELLA);
        u["nombre"] = "Unidad".into();
        v["data"]["unidades"] = json!([u]);
    });
    aplicar(&a.pool, &Catalogo, &e).await;
    a.poner(
        &id,
        &[
            (PAPEL, CAJA, "118.50"),
            (CERVEZA, BOTELLA, "7"),
            (PAPEL, PAQUETE, "12.5"),
        ],
    )
    .await;
    let quitado = filas(&a.pool, TENANT_A, "items_lista", "valor").await[1]["id"].clone();
    let ruta = format!("/listas/{id}/items/{}", quitado.as_str().unwrap());
    a.pedir(TENANT_A, "DELETE", &ruta, &[], None).await;

    let ruta = format!("/listas/{id}/items.csv");
    let r = a.pedir(TENANT_A, "GET", &ruta, &[], None).await;
    assert_eq!(r.estado, StatusCode::OK);
    assert_eq!(r.cabeceras[header::CONTENT_TYPE], "text/csv; charset=utf-8");
    let nombre = r.cabeceras[header::CONTENT_DISPOSITION].to_str().unwrap();
    assert_eq!(
        nombre,
        format!("attachment; filename=\"lista-precios-{id}.csv\"")
    );
    assert_eq!(
        r.texto,
        "\u{feff}codigo,producto,unidad,factor,valor,incluye_impuesto\r\n\
         '=CMD,\"Cerveza \"\"Ñ\"\", 620 ml\",Unidad,1,7,true\r\n\
         PAP-A4-75,Papel bond A4 75 g,Caja x 10,10,118.5,true\r\n"
    );
}

/// IDOR: lo de otra empresa no existe, y su nombre no estorba.
#[tokio::test]
async fn aislamiento_entre_empresas() {
    let a = app().await;
    let id = a.lista(TENANT_A, datos("General", json!({}))).await;
    let r = a.items(&id, &[(PAPEL, PAQUETE, "1")]).await;
    let item = r.v["items"][0]["id"].as_str().unwrap().to_owned();
    let antes = (
        a.listas().await,
        filas(&a.pool, TENANT_A, "items_lista", "id").await,
    );
    let d = Some(datos("Robada", json!({})));
    let items =
        Some(json!({"items": [{"productoId": PAPEL, "productoUnidadId": PAQUETE, "valor": "0"}]}));
    for (m, ruta, cuerpo) in [
        ("PUT", format!("/listas/{id}"), d),
        ("POST", format!("/listas/{id}/predeterminar"), None),
        ("POST", format!("/listas/{id}/activar"), None),
        ("POST", format!("/listas/{id}/desactivar"), None),
        ("PUT", format!("/listas/{id}/items"), items),
        ("DELETE", format!("/listas/{id}/items/{item}"), None),
        ("GET", format!("/listas/{id}/items.csv"), None),
        ("GET", "/otra".to_owned(), None),
    ] {
        let r = a
            .pedir(TENANT_B, m, &ruta, &[("if-match", "\"1\"")], cuerpo)
            .await;
        assert_eq!(r.estado, StatusCode::NOT_FOUND, "{m} {ruta}");
        assert_eq!(r.v["instance"], format!("/api/precios{ruta}"));
    }
    assert_eq!(
        antes,
        (
            a.listas().await,
            filas(&a.pool, TENANT_A, "items_lista", "id").await
        )
    );
    let r = a.alta(TENANT_B, datos("General", json!({}))).await;
    assert_eq!(
        (r.estado, &r.v["predeterminada"]),
        (StatusCode::CREATED, &json!(true))
    );
    let r = a.pedir(TENANT_A, "GET", "/listas", &[], None).await;
    assert_eq!(r.estado, StatusCode::METHOD_NOT_ALLOWED);
    // La tabla de rutas de lectura no admite escribir.
    let r = a
        .pedir(TENANT_A, "DELETE", &format!("/listas/{id}"), &[], None)
        .await;
    assert_eq!(r.estado, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn seguridad_del_rest() {
    let a = app().await;
    let id = a.lista(TENANT_A, datos("General", json!({}))).await;
    let x = Uuid::now_v7();
    // La batería rota la clave del IdP: sirve para todas las rutas, una tras otra.
    for (m, ruta, rol, sin) in [
        (
            Method::POST,
            "/listas".to_owned(),
            "empresa-admin",
            "vendedor",
        ),
        (
            Method::PUT,
            format!("/listas/{id}"),
            "empresa-owner",
            "almacenero",
        ),
        (
            Method::POST,
            format!("/listas/{id}/predeterminar"),
            "empresa-admin",
            "cajero",
        ),
        (
            Method::POST,
            format!("/listas/{id}/activar"),
            "empresa-admin",
            "vendedor",
        ),
        (
            Method::POST,
            format!("/listas/{x}/desactivar"),
            "empresa-admin",
            "vendedor",
        ),
        (
            Method::PUT,
            format!("/listas/{id}/items"),
            "empresa-admin",
            "reportes-lectura",
        ),
        (
            Method::DELETE,
            format!("/listas/{id}/items/{x}"),
            "empresa-admin",
            "vendedor",
        ),
        (
            Method::GET,
            format!("/listas/{id}/items.csv"),
            "vendedor",
            "otro-rol",
        ),
    ] {
        let ruta = format!("/api/precios{ruta}");
        Bateria {
            idp: &a.idp,
            valido: a.idp.usuario(TENANT_A, &[rol]),
            sin_permiso: Some(a.idp.usuario(TENANT_A, &[sin])),
        }
        .ejecutar(|t| {
            let (app, m, ruta) = (a.rutas.clone(), m.clone(), ruta.clone());
            async move { llamada_http(&app, m, &ruta, &t, Some(json!({}))).await }
        })
        .await;
    }
    // Una cuenta de servicio no usa el REST.
    let t = a.idp.firmar(&a.idp.servicio("svc-ventas"));
    let r = llamada_http(
        &a.rutas,
        Method::GET,
        &format!("/api/precios/listas/{id}/items.csv"),
        &t,
        None,
    )
    .await;
    assert_eq!(r, Resultado::Prohibido);
}

/// Productos con una sola unidad (id de unidad = id de producto).
async fn sembrar_productos(a: &App, n: usize) -> Vec<Uuid> {
    let ids: Vec<Uuid> = (0..n).map(|_| Uuid::now_v7()).collect();
    let mut tx = TxTenant::iniciar(&a.pool, tenant(TENANT_A)).await.unwrap();
    for sql in [
        "INSERT INTO r_productos (tenant_id, id, codigo, nombre, categoria_id, afectacion_igv, icbper, activo, version)
         SELECT $1, p, p::text, 'P', p, '10', false, true, 1 FROM unnest($2::uuid[]) p",
        "INSERT INTO r_producto_unidades (tenant_id, id, producto_id, nombre, abreviatura, factor, es_base, activo)
         SELECT $1, p, p, 'U', 'U', 1, true, true FROM unnest($2::uuid[]) p",
    ] {
        sqlx::query(sql).bind(TENANT_A).bind(&ids).execute(&mut *tx).await.unwrap();
    }
    tx.confirmar().await.unwrap();
    ids
}

/// Lotes completos y simultáneos sobre las mismas unidades, en orden opuesto.
#[tokio::test]
async fn lotes_grandes_simultaneos() {
    let a = app().await;
    let id = a.lista(TENANT_A, datos("General", json!({}))).await;
    let ids = sembrar_productos(&a, 1000).await;
    let lote = |v: &'static str, reves: bool| {
        let mut l: Vec<_> = ids.iter().map(|&p| (p, p, v)).collect();
        if reves {
            l.reverse();
        }
        l
    };
    let lotes = [
        lote("1", false),
        lote("2", true),
        lote("3", false),
        lote("4", true),
    ];
    let rs = join_all(lotes.iter().map(|l| a.items(&id, l))).await;
    for r in &rs {
        assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
        assert_eq!(r.v["items"].as_array().unwrap().len(), 1000);
    }
    let f = filas(&a.pool, TENANT_A, "items_lista", "id").await;
    assert_eq!(f.len(), 1000);
    assert!(
        f.iter()
            .all(|i| i["version"] == 4 && i["valor"] == f[0]["valor"])
    );
}

#[tokio::test]
async fn snapshot_por_paginas() {
    let a = app().await;
    // Empresa sin listas: una página vacía.
    assert_eq!(solicitar_snapshots(&a.pool, &[TENANT_B]).await.unwrap(), 1);
    let e = eventos(&a.pool, TENANT_B).await;
    assert_eq!(
        (&e[0].1["listas"], &e[0].1["items"]),
        (&json!([]), &json!([]))
    );

    let general = a
        .lista(TENANT_A, datos("General", json!({"incluyeImpuesto": true})))
        .await;
    let norte = a
        .lista(
            TENANT_A,
            datos("Norte", json!({"establecimientoIds": [NORTE]})),
        )
        .await;
    a.accion(&norte, "desactivar").await;
    let ids = sembrar_productos(&a, 1000).await;
    let lote: Vec<_> = ids.iter().map(|&p| (p, p, "1.5")).collect();
    a.poner(&general, &lote).await;
    a.poner(&norte, &[(PAPEL, PAQUETE, "2")]).await;
    let item = filas(&a.pool, TENANT_A, "items_lista", "id").await[0].clone();
    let ruta = format!("/listas/{general}/items/{}", item["id"].as_str().unwrap());
    a.pedir(TENANT_A, "DELETE", &ruta, &[], None).await;
    vaciar_outbox(&a.pool, TENANT_A).await;

    // Repetir la empresa no la duplica.
    let n = solicitar_snapshots(&a.pool, &[TENANT_A, TENANT_A])
        .await
        .unwrap();
    assert_eq!(n, 2);
    let e = eventos(&a.pool, TENANT_A).await;
    assert!(e.iter().all(|(t, _)| t == "PreciosSnapshot"));
    let paginas: Vec<&Value> = e.iter().map(|(_, d)| d).collect();
    assert_eq!(paginas[0]["snapshotId"], paginas[1]["snapshotId"]);
    for (n, p) in paginas.iter().enumerate() {
        assert_eq!(
            (&p["pagina"], &p["totalPaginas"]),
            (&json!(n + 1), &json!(2))
        );
    }
    let listas = paginas[0]["listas"].as_array().unwrap();
    assert_eq!(listas.len(), 2);
    assert_eq!(
        (&listas[1]["activo"], &listas[1]["establecimientoIds"]),
        (&json!(false), &json!([NORTE]))
    );
    assert_eq!(paginas[0]["items"].as_array().unwrap().len(), 1000);
    assert!(paginas[1]["listas"].as_array().unwrap().is_empty());
    // El quitado va con valor null y su versión.
    let quitado = &paginas[0]["items"][0];
    assert_eq!(
        (&quitado["valor"], &quitado["version"]),
        (&Value::Null, &json!(2))
    );
    let ultimo = &paginas[1]["items"][0];
    assert_eq!(
        (&ultimo["listaId"], &ultimo["incluyeImpuesto"]),
        (&json!(norte), &json!(false))
    );
    assert_eq!(paginas[1]["items"].as_array().unwrap().len(), 1);

    // Todas, y una desconocida no encola nada.
    vaciar_outbox(&a.pool, TENANT_A).await;
    assert_eq!(solicitar_snapshots(&a.pool, &[]).await.unwrap(), 3);
    vaciar_outbox(&a.pool, TENANT_A).await;
    let r = solicitar_snapshots(&a.pool, &[TENANT_A, Uuid::now_v7()]).await;
    assert!(matches!(r, Err(ErrorSnapshots::Desconocido(_))));
    assert!(eventos(&a.pool, TENANT_A).await.is_empty());
}
