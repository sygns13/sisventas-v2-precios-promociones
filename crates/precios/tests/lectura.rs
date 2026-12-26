//! H-PRE-05 y H-PRE-06 con PostgreSQL: subgrafo y simulador.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

mod comun;

use std::collections::HashSet;

use axum::Extension;
use comun::{
    aplicar,
    app::{
        App, BOTELLA, CAJA, CERVEZA, NORTE, PAPEL, PAQUETE, PRINCIPAL, R, app, app_con, campos,
        tenant,
    },
    casos,
    catalogo::{CatalogoFalso, producto, remotos},
    evento,
    grpc::{Cliente, linea, venta},
    sql::Consultas,
};
use http::{Method, StatusCode};
use precios::{
    graphql::EsperaLote,
    listas::{self, Autor},
    promociones::{self, Reloj},
    replicas::{Catalogo, Organizacion},
};
use serde_json::{Value, json};
use sv_plataforma::{
    datos::TxTenant,
    testkit::{Bateria, Resultado, TENANT_A, TENANT_B, llamada_http},
};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::{Uuid, uuid};

const PAPELERIA: Uuid = uuid!("01938f00-0000-7000-8000-0000000c0001");
const BEBIDAS: Uuid = uuid!("01938f00-0000-7000-8000-0000000c0002");
const ANDINA: Uuid = uuid!("01938f00-0000-7000-8000-0000000c0101");

fn autor(t: Uuid) -> Autor {
    Autor {
        tenant: tenant(t),
        sub: "ana".into(),
    }
}

fn con(mut v: Value, otros: &Value) -> Value {
    let otros = otros.as_object().unwrap().clone();
    v.as_object_mut().unwrap().extend(otros);
    v
}

/// Vigencia de ayer a `dias` desde hoy.
fn vigencia(dias: i64) -> Value {
    let iso = |d| {
        let t = OffsetDateTime::now_utc().replace_nanosecond(0).unwrap() + Duration::days(d);
        t.format(&Rfc3339).unwrap()
    };
    json!({"vigenteDesde": iso(-1), "vigenteHasta": iso(dias)})
}

fn pct(v: &str) -> Value {
    json!({"tipo": "PORCENTAJE", "valor": v})
}

impl App {
    /// Respuesta de `POST /graphql` de un vendedor.
    async fn graphql(&self, t: Uuid, consulta: &str, variables: Value) -> Value {
        let token = self.idp.firmar(&self.idp.usuario(t, &["vendedor"]));
        let r = self
            .enviar_a(
                "/graphql",
                &token,
                json!({"query": consulta, "variables": variables}),
            )
            .await;
        assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
        r.v
    }

    /// `data` de una consulta sin errores.
    async fn leer(&self, t: Uuid, consulta: &str, variables: Value) -> Value {
        let mut r = self.graphql(t, consulta, variables).await;
        assert_eq!(r.get("errors"), None, "{r}");
        r["data"].take()
    }

    /// Código del único error.
    async fn codigo(&self, consulta: &str, variables: Value) -> String {
        let r = self.graphql(TENANT_A, consulta, variables).await;
        assert_eq!(r["errors"].as_array().unwrap().len(), 1, "{r}");
        r["errors"][0]["extensions"]["code"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn simular(&self, t: Uuid, d: Value) -> R {
        self.pedir(t, "POST", "/simular", &[], Some(d)).await
    }

    async fn lista(&self, t: Uuid, datos: Value, precios: &[(Uuid, Uuid, &str)]) -> Uuid {
        let d = con(
            json!({"nombre": Uuid::now_v7(), "vigenteDesde": "2026-01-01"}),
            &datos,
        );
        let l = listas::crear(&self.pool, &autor(t), serde_json::from_value(d).unwrap())
            .await
            .unwrap();
        if !precios.is_empty() {
            let items: Vec<Value> = precios
                .iter()
                .map(|(p, u, v)| json!({"productoId": p, "productoUnidadId": u, "valor": v}))
                .collect();
            let items = serde_json::from_value(json!({"items": items})).unwrap();
            let r = remotos("http://127.0.0.1:1").await;
            listas::guardar_items(&self.pool, &r, &autor(t), l.id, items)
                .await
                .unwrap();
        }
        l.id
    }

    async fn promocion(&self, tipo: &str, regla: Value, beneficio: Value, otros: Value) -> String {
        let d = con(
            vigencia(10),
            &json!({"nombre": "P", "tipo": tipo, "regla": regla, "beneficio": beneficio}),
        );
        let d = serde_json::from_value(con(d, &otros)).unwrap();
        let r = remotos("http://127.0.0.1:1").await;
        let p = promociones::crear(&self.pool, &r, &autor(TENANT_A), d, Reloj::Base).await;
        p.unwrap().id.to_string()
    }

    /// Productos activos con una unidad base y una caja de 12, sin marca.
    async fn productos(&self, n: usize) -> Vec<(Uuid, Uuid, Uuid)> {
        let ids: Vec<_> = (0..n)
            .map(|_| (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()))
            .collect();
        let mut tx = TxTenant::iniciar(&self.pool, tenant(TENANT_A))
            .await
            .unwrap();
        let ps = ids.iter().map(|(p, b, c)| {
            json!({"id": p, "codigo": p, "nombre": "Producto", "categoriaId": BEBIDAS, "marcaId": null,
                   "afectacionIgv": "10", "codigoTasa": null, "isc": null, "icbper": false, "activo": true, "version": 1,
                   "unidades": [
                     {"id": b, "nombre": "U", "abreviatura": "U", "factor": "1", "esBase": true, "activo": true},
                     {"id": c, "nombre": "C", "abreviatura": "C", "factor": "12", "esBase": false, "activo": true}]})
        });
        let ps = serde_json::from_value(ps.collect()).unwrap();
        precios::replicas::guardar_productos(&mut tx, ps)
            .await
            .unwrap();
        tx.confirmar().await.unwrap();
        ids
    }
}

const PRECIOS: &str = "query($r: [_Any!]!, $e: ID, $l: ID) { _entities(representations: $r) {
    ... on ProductoUnidad { id precio(establecimientoId: $e, listaId: $l) {
        valorUnitario precioConImpuesto derivado } } } }";

const PRECIOS_CON_LISTA: &str = "query($r: [_Any!]!) { _entities(representations: $r) {
    ... on ProductoUnidad { precio { valorUnitario lista { nombre } } } } }";

const PROMOCIONES: &str = "query($r: [_Any!]!, $e: ID) { _entities(representations: $r) {
    ... on Producto { promocionVigente(establecimientoId: $e) { id estado aplicaA } } } }";

fn representaciones(tipo: &str, ids: impl IntoIterator<Item = Uuid>) -> Value {
    ids.into_iter()
        .map(|id| json!({"__typename": tipo, "id": id}))
        .collect()
}

fn unidades(ids: impl IntoIterator<Item = Uuid>) -> Value {
    json!({"r": representaciones("ProductoUnidad", ids)})
}

/// `[valorUnitario, precioConImpuesto, derivado]`.
fn precio(v: &str, p: &str, derivado: bool) -> Value {
    json!({"valorUnitario": v, "precioConImpuesto": p, "derivado": derivado})
}

#[tokio::test]
async fn precio_segun_la_lista() {
    let a = app().await;
    // La predeterminada, con impuesto, da el paquete y deriva la caja.
    let general = json!({"nombre": "General", "incluyeImpuesto": true, "derivarPorFactor": true});
    a.lista(TENANT_A, general, &[(PAPEL, PAQUETE, "11.80")])
        .await;
    // La del Norte, sin impuesto, da la botella, con ISC fijo de 2.25.
    let norte = json!({"nombre": "Norte", "establecimientoIds": [NORTE]});
    a.lista(TENANT_A, norte, &[(CERVEZA, BOTELLA, "5")]).await;
    let mayor = a
        .lista(TENANT_A, json!({"nombre": "Mayor"}), &[(PAPEL, CAJA, "80")])
        .await;
    let futura = json!({"nombre": "Futura", "vigenteDesde": "2090-01-01"});
    let futura = a.lista(TENANT_A, futura, &[(PAPEL, CAJA, "70")]).await;

    let pedir = async |t, e: Option<Uuid>, l: Option<Uuid>| {
        let v = con(
            unidades([PAQUETE, CAJA, BOTELLA, Uuid::now_v7()]),
            &json!({"e": e, "l": l}),
        );
        let r = a.leer(t, PRECIOS, v).await;
        let r = r["_entities"].as_array().unwrap().iter();
        r.map(|x| x["precio"].clone()).collect::<Vec<_>>()
    };
    let nada = Value::Null;
    let paquete = precio("10", "11.8", false);
    let caja = precio("100", "118", true);
    let botella = precio("5", "8.555", false);
    let r = pedir(TENANT_A, Some(PRINCIPAL), None).await;
    assert_eq!(
        r,
        [paquete.clone(), caja.clone(), nada.clone(), nada.clone()]
    );
    assert_eq!(
        pedir(TENANT_A, None, None).await,
        r,
        "sin establecimiento, la predeterminada"
    );
    let r = pedir(TENANT_A, Some(NORTE), None).await;
    assert_eq!(r, [paquete, caja, botella, nada.clone()]);
    // Con una lista pedida, solo esa (R457); si no rige, nada.
    let r = pedir(TENANT_A, None, Some(mayor)).await;
    assert_eq!(
        r,
        [
            nada.clone(),
            precio("80", "94.4", false),
            nada.clone(),
            nada.clone()
        ]
    );
    assert_eq!(
        pedir(TENANT_A, None, Some(futura)).await,
        vec![nada.clone(); 4]
    );
    // Las mismas unidades en otra empresa, sin listas; tampoco ve la lista de A.
    assert_eq!(pedir(TENANT_B, None, None).await, vec![nada.clone(); 4]);
    assert_eq!(pedir(TENANT_B, None, Some(mayor)).await, vec![nada; 4]);

    let mal = con(unidades([CAJA]), &json!({"e": "x"}));
    assert_eq!(a.codigo(PRECIOS, mal).await, "BAD_USER_INPUT");
}

/// La página de `BuscarParaVenta` (04 design §3.3): una consulta SQL para todos
/// los precios, tenga las filas que tenga.
#[tokio::test]
async fn una_consulta_por_pagina() {
    let mut a = app().await;
    // Holgada: la cuenta no depende de lo rápida que sea la PC.
    let espera = EsperaLote(std::time::Duration::from_millis(100));
    a.rutas = a.rutas.clone().layer(Extension(espera));
    let ps = a.productos(50).await;
    let precios: Vec<_> = ps.iter().map(|(p, b, _)| (*p, *b, "10")).collect();
    let general = json!({"nombre": "General", "derivarPorFactor": true});
    a.lista(TENANT_A, general, &precios).await;
    let marca = json!({"productoIds": ps.iter().map(|p| p.0).collect::<Vec<_>>()});
    a.promocion("PRODUCTO", marca.clone(), pct("5"), json!({}))
        .await;
    a.promocion("PRODUCTO", marca, pct("8"), json!({})).await;
    let pagina = |n: usize| ps.iter().take(n).flat_map(|(_, b, c)| [*b, *c]);
    let con_est = |v: Value| con(v, &json!({"e": PRINCIPAL}));
    // Deja las tasas y las promociones en la caché, como tras la primera petición.
    a.leer(TENANT_A, PRECIOS, con_est(unidades(pagina(1))))
        .await;

    let c = Consultas::contar();
    for n in [1, 15, 50] {
        let r = a
            .leer(TENANT_A, PRECIOS, con_est(unidades(pagina(n))))
            .await;
        let r = r["_entities"].as_array().unwrap();
        assert_eq!(r.len(), 2 * n);
        assert!(
            r.iter()
                .all(|x| x["precio"]["precioConImpuesto"].is_string())
        );
        let sql = c.de_datos();
        assert_eq!(sql.len(), 1, "{n} productos: {sql:#?}");
        assert!(sql[0].contains("items_lista"), "{sql:?}");
        // El detalle de la lista, si se pide, es una más.
        a.leer(TENANT_A, PRECIOS_CON_LISTA, unidades(pagina(n)))
            .await;
        assert_eq!(c.de_datos().len(), 2, "{n} productos, con lista");
        // Productos, precios para elegir entre dos, hora y promociones, y nombres.
        let v = con_est(json!({"r": representaciones("Producto", ps.iter().take(n).map(|p| p.0))}));
        let r = a.leer(TENANT_A, PROMOCIONES, v).await;
        assert!(
            r["_entities"]
                .as_array()
                .unwrap()
                .iter()
                .all(|x| x["promocionVigente"]["id"].is_string())
        );
        let sql = c.de_datos();
        assert_eq!(sql.len(), 4, "{n} productos, promoción: {sql:#?}");
    }
}

/// Un producto que no se puede calcular no tapa a los demás de la página.
#[tokio::test]
async fn precio_que_no_se_puede_calcular() {
    let a = app().await;
    let general = a
        .lista(
            TENANT_A,
            json!({}),
            &[(PAPEL, CAJA, "100"), (CERVEZA, BOTELLA, "5")],
        )
        .await;
    let e = evento("catalogo/ejemplos/ProductoActualizado", TENANT_A, |v| {
        v["data"]["id"] = json!(PAPEL);
        v["data"]["codigoTasa"] = "IGV 99 %".into();
        v["data"]["version"] = 99.into();
        v["aggregateversion"] = 99.into();
        v["data"]["unidades"] = json!([{"id": CAJA, "unidadMedidaId": CAJA, "nombre": "Caja", "abreviatura": "C",
            "codigoUnidadSunat": "BX", "factor": "1", "esBase": true, "codigoBarras": null, "activo": true}]);
    });
    aplicar(&a.pool, &Catalogo, &e).await;

    let r = a
        .graphql(TENANT_A, PRECIOS, unidades([CAJA, BOTELLA]))
        .await;
    let e = &r["data"]["_entities"];
    assert_eq!(e[0], json!({"id": CAJA, "precio": null}), "{r}");
    assert_eq!(e[1]["precio"]["precioConImpuesto"], "8.555", "{r}");
    assert_eq!(r["errors"].as_array().unwrap().len(), 1);
    assert_eq!(r["errors"][0]["extensions"]["code"], "SIN_TASA_VIGENTE");
    // async-graphql no pone el índice de la entidad.
    assert_eq!(r["errors"][0]["path"], json!(["_entities", "precio"]));

    let items = "query($l: ID!) { itemsLista(listaId: $l) { items { valor precioConImpuesto } } }";
    let r = a.graphql(TENANT_A, items, json!({"l": general})).await;
    let e = &r["data"]["itemsLista"]["items"];
    assert_eq!(
        e[0],
        json!({"valor": "5", "precioConImpuesto": "8.555"}),
        "{r}"
    );
    assert_eq!(e[1], json!({"valor": "100", "precioConImpuesto": null}));
    assert_eq!(r["errors"][0]["extensions"]["code"], "SIN_TASA_VIGENTE");

    let r = a
        .simular(
            TENANT_A,
            json!({"productoId": PAPEL, "productoUnidadId": CAJA, "cantidad": "1"}),
        )
        .await;
    assert_eq!(campos(&r), ["productoId"]);
    assert_eq!(r.v["codigo"], "SIN_TASA_VIGENTE");
}

#[tokio::test]
async fn promocion_vigente() {
    let a = app().await;
    let ps = a.productos(4).await;
    let [solo_norte, volumen, varias, sin_precio] = [ps[0], ps[1], ps[2], ps[3]];
    a.lista(TENANT_A, json!({}), &[(varias.0, varias.1, "10")])
        .await;
    let de = |p: Uuid| json!({"productoIds": [p]});
    let monto = |v: &str| json!({"tipo": "MONTO_UNITARIO", "valor": v});
    let en_norte = json!({"todosEstablecimientos": false, "establecimientoIds": [NORTE]});
    let norte = a
        .promocion("PRODUCTO", de(solo_norte.0), pct("5"), en_norte)
        .await;
    // La condición depende del pedido: se informa igual.
    let regla = json!({"productoId": volumen.0, "cantidadMinimaBase": "100"});
    let por_volumen = a.promocion("VOLUMEN", regla, pct("5"), json!({})).await;
    // En 10 soles: 5 % = 0.50 y 0.80 por unidad.
    a.promocion("PRODUCTO", de(varias.0), pct("5"), vigencia(2))
        .await;
    let ocho = a
        .promocion("PRODUCTO", de(varias.0), monto("0.8"), json!({}))
        .await;
    // Sin precio no se comparan: la que vence antes.
    a.promocion("PRODUCTO", de(sin_precio.0), pct("50"), json!({}))
        .await;
    let antes = a
        .promocion("PRODUCTO", de(sin_precio.0), pct("1"), vigencia(2))
        .await;
    // No cuentan: una futura, una pausada y el requisito de un combo.
    let futura =
        json!({"vigenteDesde": "2090-01-01T00:00:00Z", "vigenteHasta": "2091-01-01T00:00:00Z"});
    a.promocion("MARCA", json!({"marcaIds": [ANDINA]}), pct("90"), futura)
        .await;
    let pausada = a
        .promocion(
            "CATEGORIA",
            json!({"categoriaIds": [PAPELERIA]}),
            pct("90"),
            json!({}),
        )
        .await;
    promociones::pausar(
        &a.pool,
        &autor(TENANT_A),
        pausada.parse().unwrap(),
        true,
        Reloj::Base,
    )
    .await
    .unwrap();
    let combo = json!({"productoBeneficiadoId": CERVEZA, "requiereProductos": [PAPEL], "requiereTodos": false});
    let combo = a.promocion("COMBO", combo, pct("10"), json!({})).await;

    let todos = [
        solo_norte.0,
        volumen.0,
        varias.0,
        sin_precio.0,
        PAPEL,
        CERVEZA,
        Uuid::now_v7(),
    ];
    let pedir = async |t, e: Option<Uuid>| {
        let v = json!({"r": representaciones("Producto", todos), "e": e});
        let r = a.leer(t, PROMOCIONES, v).await;
        let r = r["_entities"].as_array().unwrap().iter();
        r.map(|x| x["promocionVigente"]["id"].as_str().map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let mut espera = vec![
        None,
        Some(por_volumen),
        Some(ocho),
        Some(antes),
        None,
        Some(combo),
        None,
    ];
    assert_eq!(pedir(TENANT_A, Some(PRINCIPAL)).await, espera);
    assert_eq!(pedir(TENANT_A, None).await, espera);
    espera[0] = Some(norte);
    assert_eq!(pedir(TENANT_A, Some(NORTE)).await, espera);
    assert_eq!(pedir(TENANT_B, Some(NORTE)).await, vec![None; 7]);
}

/// Con el módulo apagado no hay promoción vigente, pero la pantalla las lista.
#[tokio::test]
async fn modulo_de_promociones_apagado() {
    let a = app().await;
    a.promocion(
        "PRODUCTO",
        json!({"productoIds": [PAPEL]}),
        pct("5"),
        json!({}),
    )
    .await;
    let e = evento(
        "organizacion/ejemplos/ModulosEmpresaActualizados",
        TENANT_A,
        |v| {
            v["data"]["modulos"]["promociones"] = false.into();
            v["data"]["modulos"]["version"] = 9.into();
            v["aggregateversion"] = 9.into();
        },
    );
    aplicar(&a.pool, &Organizacion, &e).await;
    let v = json!({"r": representaciones("Producto", [PAPEL])});
    let r = a.leer(TENANT_A, PROMOCIONES, v).await;
    assert_eq!(r["_entities"][0]["promocionVigente"], Value::Null);
    let r = a
        .leer(
            TENANT_A,
            "{ promociones(estado: ACTIVA) { aplicaA } }",
            json!({}),
        )
        .await;
    assert_eq!(
        r,
        json!({"promociones": [{"aplicaA": "Papel bond A4 75 g"}]})
    );
}

#[tokio::test]
async fn promociones_de_la_empresa() {
    let a = app().await;
    let ps = a.productos(6).await;
    let categorias = json!({"categoriaIds": [BEBIDAS, PAPELERIA]});
    let futura = json!({"nombre": "Escolar", "vigenteDesde": "2090-01-01T05:00:00Z",
                        "vigenteHasta": "2091-01-01T05:00:00Z"});
    a.promocion("CATEGORIA", categorias.clone(), pct("12.50"), futura)
        .await;
    let muchos: Vec<Uuid> = [PAPEL, CERVEZA]
        .into_iter()
        .chain(ps.iter().map(|p| p.0))
        .collect();
    let norte =
        json!({"nombre": "Muchos", "todosEstablecimientos": false, "establecimientoIds": [NORTE]});
    let id = a
        .promocion("PRODUCTO", json!({"productoIds": muchos}), pct("5"), norte)
        .await;
    let combo = json!({"productoBeneficiadoId": CERVEZA, "requiereProductos": [PAPEL], "requiereTodos": false});
    a.promocion(
        "COMBO",
        combo,
        pct("10"),
        json!({"nombre": "Combo", "vigenteHasta": "2080-01-01T00:00:00Z"}),
    )
    .await;
    a.promocion(
        "MARCA",
        json!({"marcaIds": [ANDINA]}),
        pct("1"),
        vigencia(1),
    )
    .await;

    let todas = "query($e: EstadoPromocion) { promociones(estado: $e) {
        id nombre tipo aplicaA regla beneficio { tipo valor } vigenteDesde vigenteHasta
        todosEstablecimientos establecimientoIds estado version } }";
    let r = a.leer(TENANT_A, todas, json!({})).await;
    let r = r["promociones"].as_array().unwrap();
    // Primero las que terminan más tarde.
    let textos: Vec<_> = r.iter().map(|p| p["aplicaA"].as_str().unwrap()).collect();
    let largo = "Papel bond A4 75 g, Cerveza 620 ml, Producto, Producto, Producto y 3 más";
    assert_eq!(
        textos,
        ["Bebidas, Papelería", "Cerveza 620 ml", largo, "Andina"]
    );
    let mut p = r[0].clone();
    p.as_object_mut().unwrap().remove("id");
    assert_eq!(
        p,
        json!({"nombre": "Escolar", "tipo": "CATEGORIA", "aplicaA": "Bebidas, Papelería", "regla": categorias,
               "beneficio": {"tipo": "PORCENTAJE", "valor": "12.5"}, "vigenteDesde": "2090-01-01T05:00:00Z",
               "vigenteHasta": "2091-01-01T05:00:00Z", "todosEstablecimientos": true, "establecimientoIds": [],
               "estado": "PROGRAMADA", "version": 1})
    );
    assert_eq!(r[2]["id"], *id);
    assert_eq!(r[2]["establecimientoIds"], json!([NORTE]));
    for (estado, n) in [
        ("PROGRAMADA", 1),
        ("ACTIVA", 3),
        ("PAUSADA", 0),
        ("VENCIDA", 0),
    ] {
        let r = a.leer(TENANT_A, todas, json!({"e": estado})).await;
        assert_eq!(r["promociones"].as_array().unwrap().len(), n, "{estado}");
    }
    let r = a.leer(TENANT_B, todas, json!({})).await;
    assert_eq!(r["promociones"], json!([]));
}

#[tokio::test]
async fn listas_e_items() {
    let a = app().await;
    let general = a
        .lista(
            TENANT_A,
            json!({"nombre": "General", "incluyeImpuesto": true}),
            &[
                (PAPEL, PAQUETE, "11.80"),
                (PAPEL, CAJA, "100"),
                (CERVEZA, BOTELLA, "10"),
            ],
        )
        .await;
    // Una que aún no rige se puede preparar y ver con sus precios.
    let futura = json!({"nombre": "Año nuevo", "vigenteDesde": "2090-01-01", "vigenteHasta": "2090-12-31",
                        "derivarPorFactor": true, "redondeoDerivado": "HALF_UP_2", "establecimientoIds": [NORTE]});
    let futura = a.lista(TENANT_A, futura, &[(PAPEL, CAJA, "80")]).await;
    let vieja = a.lista(TENANT_A, json!({"nombre": "Vieja"}), &[]).await;
    listas::cambiar_estado(&a.pool, &autor(TENANT_A), vieja, false)
        .await
        .unwrap();

    let cabeceras = "query($a: Boolean) { listasPrecios(activo: $a) { id nombre moneda incluyeImpuesto predeterminada
        derivarPorFactor redondeoDerivado vigenteDesde vigenteHasta establecimientoIds activo version } }";
    let nombres = async |t, activo: Value| {
        let r = a.leer(t, cabeceras, json!({"a": activo})).await;
        let r = r["listasPrecios"].as_array().unwrap().iter();
        r.map(|l| l["nombre"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        nombres(TENANT_A, Value::Null).await,
        ["General", "Año nuevo", "Vieja"]
    );
    assert_eq!(
        nombres(TENANT_A, true.into()).await,
        ["General", "Año nuevo"]
    );
    assert_eq!(nombres(TENANT_A, false.into()).await, ["Vieja"]);
    assert!(nombres(TENANT_B, Value::Null).await.is_empty());
    let r = a.leer(TENANT_A, cabeceras, json!({})).await;
    assert_eq!(
        r["listasPrecios"][1],
        json!({"id": futura, "nombre": "Año nuevo", "moneda": "PEN", "incluyeImpuesto": false,
               "predeterminada": false, "derivarPorFactor": true, "redondeoDerivado": "HALF_UP_2",
               "vigenteDesde": "2090-01-01", "vigenteHasta": "2090-12-31", "establecimientoIds": [NORTE],
               "activo": true, "version": 1})
    );

    let items = "query($l: ID!, $b: String, $c: ID, $p: Int, $t: Int) {
        itemsLista(listaId: $l, buscar: $b, categoriaId: $c, pagina: $p, tamano: $t) { total pagina tamano
            items { producto { id } productoUnidad { id } valor valorUnitario precioConImpuesto version } } }";
    let r = a.leer(TENANT_A, items, json!({"l": futura})).await;
    assert_eq!(
        r["itemsLista"],
        json!({"total": 1, "pagina": 0, "tamano": 50, "items": [{
            "producto": {"id": PAPEL}, "productoUnidad": {"id": CAJA}, "valor": "80", "valorUnitario": "80",
            "precioConImpuesto": "94.4", "version": 1}]})
    );
    // Por código y luego por factor; el total no depende de la página.
    let pagina = async |v: Value| {
        let r = a
            .leer(TENANT_A, items, con(json!({"l": general}), &v))
            .await;
        let r = &r["itemsLista"];
        let u = r["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["productoUnidad"]["id"].clone());
        (r["total"].as_i64().unwrap(), u.collect::<Vec<_>>())
    };
    let ids = |u: &[Uuid]| u.iter().map(|u| json!(u)).collect::<Vec<_>>();
    assert_eq!(pagina(json!({})).await, (3, ids(&[BOTELLA, PAQUETE, CAJA])));
    assert_eq!(pagina(json!({"t": 2})).await, (3, ids(&[BOTELLA, PAQUETE])));
    assert_eq!(pagina(json!({"t": 2, "p": 1})).await, (3, ids(&[CAJA])));
    assert_eq!(pagina(json!({"t": 100, "p": i32::MAX})).await, (3, vec![]));
    let papel = (2, ids(&[PAQUETE, CAJA]));
    for b in ["papel", "BOND pápel", "pap-a4", " 75  papel "] {
        assert_eq!(pagina(json!({"b": b})).await, papel, "{b}");
    }
    for b in ["papel cerveza", "%", "_", "\\", "papel'"] {
        assert_eq!(pagina(json!({"b": b})).await, (0, vec![]), "{b}");
    }
    assert_eq!(pagina(json!({"b": ""})).await.0, 3);
    assert_eq!(pagina(json!({"c": PAPELERIA})).await, papel);
    assert_eq!(pagina(json!({"c": PAPELERIA, "b": "cerveza"})).await.0, 0);
    // Un ítem quitado ya no está.
    let r = a
        .leer(
            TENANT_A,
            "query($l: ID!) { itemsLista(listaId: $l) { items { id } } }",
            json!({"l": futura}),
        )
        .await;
    let item = r["itemsLista"]["items"][0]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    listas::quitar_item(&a.pool, &autor(TENANT_A), futura, item)
        .await
        .unwrap();
    let r = a.leer(TENANT_A, items, json!({"l": futura})).await;
    assert_eq!(r["itemsLista"]["total"], 0);

    for (v, codigo) in [
        (json!({"t": 101}), "BAD_USER_INPUT"),
        (json!({"t": 0}), "BAD_USER_INPUT"),
        (json!({"p": -1}), "BAD_USER_INPUT"),
        (json!({"l": "x"}), "BAD_USER_INPUT"),
        (json!({"c": "x"}), "BAD_USER_INPUT"),
        (json!({"l": Uuid::now_v7()}), "NOT_FOUND"),
    ] {
        assert_eq!(
            a.codigo(items, con(json!({"l": general}), &v)).await,
            codigo,
            "{v}"
        );
    }
    let r = a.graphql(TENANT_B, items, json!({"l": general})).await;
    assert_eq!(r["errors"][0]["extensions"]["code"], "NOT_FOUND");
}

const SIMULAR: &str = "query($d: SimulacionDatos!) { simular(datos: $d) { listaId incluyeImpuesto precioLista cantidad
    importeLista promocion { id nombre tipo regla beneficio { tipo valor } } descuento subtotal isc tasaIgv igv icbper
    total } }";

/// Igual que en el REST, sin ceros a la derecha en los montos.
fn normal(v: &Value) -> Value {
    match v {
        Value::Object(m) => m.iter().map(|(k, v)| (k.clone(), normal(v))).collect(),
        Value::String(s) if s.contains('.') => {
            json!(s.trim_end_matches('0').trim_end_matches('.'))
        }
        v => v.clone(),
    }
}

/// Los dos ejemplos del diseño, con los importes de su simulador.
#[tokio::test]
async fn simulador_del_diseno() {
    let a = app().await;
    let [silla, toner, us, ut] = [(); 4].map(|()| Uuid::now_v7());
    a.catalogo.productos.lock().unwrap().extend([
        (TENANT_A, producto(silla, us, Uuid::now_v7(), "2")),
        // Aún no llegó por eventos: el simulador lo pide a Catálogo. No tiene precio.
        (TENANT_A, producto(toner, ut, Uuid::now_v7(), "2")),
    ]);
    // La silla del ejemplo no paga ISC.
    a.catalogo.productos.lock().unwrap()[0].1.isc = None;
    let r = a.catalogo.iniciar().await;
    let r = remotos(&r).await;
    precios::replicas::traer_productos(&a.pool, &r, tenant(TENANT_A), [silla])
        .await
        .unwrap();
    let lista = a
        .lista(
            TENANT_A,
            json!({}),
            &[(PAPEL, CAJA, "92"), (silla, us, "389")],
        )
        .await;
    let regla = json!({"productoId": PAPEL, "cantidadMinimaBase": "100"});
    let volumen = a
        .promocion(
            "VOLUMEN",
            regla.clone(),
            pct("5"),
            json!({"nombre": "Volumen"}),
        )
        .await;
    let combo = json!({"productoBeneficiadoId": silla, "requiereProductos": [PAPEL, CERVEZA], "requiereTodos": false});
    let combo = a
        .promocion("COMBO", combo, pct("10"), json!({"nombre": "Combo"}))
        .await;

    let papel = |n: &str| json!({"productoId": PAPEL, "productoUnidadId": CAJA, "cantidad": n, "establecimientoId": PRINCIPAL});
    let r = a.simular(TENANT_A, papel("10")).await;
    assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
    assert_eq!(
        r.v,
        json!({"listaId": lista, "incluyeImpuesto": false, "precioLista": "92", "cantidad": "10",
               "importeLista": "920.00", "promocion": {"id": volumen, "nombre": "Volumen", "tipo": "VOLUMEN",
               "regla": regla, "beneficio": {"tipo": "PORCENTAJE", "valor": "5"}}, "descuento": "46.00",
               "subtotal": "874.00", "isc": "0.00", "tasaIgv": "18.00", "igv": "157.32", "icbper": "0.00",
               "total": "1031.32"})
    );
    let r = a.simular(TENANT_A, papel("9")).await;
    assert_eq!(
        (&r.v["promocion"], &r.v["total"]),
        (&Value::Null, &json!("977.04"))
    );

    let sillas = |otros: &[Uuid]| json!({"productoId": silla, "productoUnidadId": us, "cantidad": "2.0", "otrosProductoIds": otros});
    // La cerveza no tiene precio: cumple la condición y no suma.
    let r = a.simular(TENANT_A, sillas(&[CERVEZA])).await;
    assert_eq!(r.v["promocion"]["id"], *combo, "{}", r.texto);
    assert_eq!(
        (&r.v["cantidad"], &r.v["descuento"], &r.v["total"]),
        (&json!("2"), &json!("77.80"), &json!("826.24"))
    );
    // Otro que no es requisito, y que hay que pedir a Catálogo.
    let r = a.simular(TENANT_A, sillas(&[toner])).await;
    assert_eq!(
        (&r.v["promocion"], &r.v["total"]),
        (&Value::Null, &json!("918.04")),
        "{}",
        r.texto
    );

    // El subgrafo da lo mismo.
    for d in [papel("10"), papel("9"), sillas(&[CERVEZA])] {
        let rest = a.simular(TENANT_A, d.clone()).await.v;
        let r = a.leer(TENANT_A, SIMULAR, json!({"d": d})).await;
        assert_eq!(r["simular"], normal(&rest));
    }
}

/// Mismo motor que la venta: cada línea de los casos dorados que se puede
/// simular da lo que da en su documento.
#[tokio::test]
async fn simulador_igual_a_cotizar() {
    let a = app().await;
    let (mut lineas, mut con_promocion) = (0, 0);
    for c in casos::cargar(&a.pool).await {
        let Some(esperadas) = c.esperado["lineas"].as_array() else {
            continue;
        };
        let pedidas = c.cotizar["lineas"].as_array().unwrap();
        let productos: Vec<&Value> = pedidas.iter().map(|l| &l["productoId"]).collect();
        for (l, e) in pedidas.iter().zip(esperadas) {
            let otros: HashSet<&Value> = productos
                .iter()
                .copied()
                .filter(|p| **p != l["productoId"])
                .collect();
            // El simulador no tiene descuento ni precio manual, ni repite el producto.
            let repetido = productos.iter().filter(|p| ***p == l["productoId"]).count() > 1;
            if repetido || l.get("descuento").is_some() || l.get("precioManual").is_some() {
                continue;
            }
            let t = c.cotizar["tenantId"].as_str().unwrap().parse().unwrap();
            let r = a
                .simular(t, json!({
                    "productoId": l["productoId"], "productoUnidadId": l["productoUnidadId"], "cantidad": l["cantidad"],
                    "otrosProductoIds": otros, "establecimientoId": c.cotizar["establecimientoId"],
                    "fecha": c.cotizar["fecha"],
                }))
                .await;
            assert_eq!(r.estado, StatusCode::OK, "{}: {}", c.nombre, r.texto);
            let s = &r.v;
            assert_eq!(
                json!([
                    s["listaId"],
                    s["promocion"]["id"],
                    s["descuento"],
                    s["subtotal"],
                    s["isc"],
                    s["tasaIgv"],
                    s["igv"],
                    s["icbper"],
                    s["total"]
                ]),
                json!([
                    e["listaId"],
                    e["promocionId"],
                    e["descuento"],
                    e["baseImponible"],
                    e["isc"],
                    e["tasaIgv"],
                    e["igv"],
                    e["icbper"],
                    e["total"]
                ]),
                "{} {}",
                c.nombre,
                l["lineaId"]
            );
            lineas += 1;
            con_promocion += usize::from(e["promocionId"].is_string());
        }
    }
    assert!(
        lineas >= 40 && con_promocion >= 10,
        "{lineas} líneas, {con_promocion} con promoción"
    );

    // Y con los datos de hoy, contra el gRPC que usa Ventas.
    a.lista(
        TENANT_A,
        json!({"incluyeImpuesto": true}),
        &[(CERVEZA, BOTELLA, "9.99")],
    )
    .await;
    let c = Cliente::nuevo(&a.grpc().await, &a.idp).await;
    let mut v = venta(TENANT_A, vec![linea("1", CERVEZA, BOTELLA, "7.5")]);
    v.fecha = listas::hoy().to_string();
    let r = c.cotizar(v).await.unwrap();
    let s = a
        .simular(
            TENANT_A,
            json!({"productoId": CERVEZA, "productoUnidadId": BOTELLA, "cantidad": "7.5",
                                  "establecimientoId": PRINCIPAL}),
        )
        .await
        .v;
    let l = &r.lineas[0];
    assert_eq!(
        json!([s["subtotal"], s["isc"], s["igv"], s["total"]]),
        json!([l.base_imponible, l.isc, l.igv, l.total])
    );
    // 9.99 × 7.5 = 74.925
    assert_eq!(
        (&s["importeLista"], &s["incluyeImpuesto"]),
        (&json!("74.93"), &json!(true))
    );
}

#[tokio::test]
async fn simulaciones_invalidas() {
    let a = app().await;
    a.lista(
        TENANT_A,
        json!({}),
        &[(PAPEL, CAJA, "92"), (CERVEZA, BOTELLA, "5")],
    )
    .await;
    let base = json!({"productoId": PAPEL, "productoUnidadId": CAJA, "cantidad": "1"});
    let nuevo = Uuid::now_v7();
    for (d, campo, codigo) in [
        (json!({"cantidad": "0"}), "cantidad", None),
        (json!({"cantidad": "-1"}), "cantidad", None),
        (json!({"cantidad": "1.0000001"}), "cantidad", None),
        (
            json!({"otrosProductoIds": [PAPEL]}),
            "otrosProductoIds[0]",
            None,
        ),
        (
            json!({"otrosProductoIds": [CERVEZA, CERVEZA]}),
            "otrosProductoIds[1]",
            None,
        ),
        (
            json!({"otrosProductoIds": [nuevo]}),
            "otrosProductoIds[0]",
            None,
        ),
        (
            json!({"otrosProductoIds": vec![CERVEZA; 1001]}),
            "otrosProductoIds",
            None,
        ),
        (
            json!({"productoUnidadId": PAQUETE}),
            "productoUnidadId",
            Some("SIN_PRECIO"),
        ),
        (
            json!({"listaId": nuevo}),
            "productoUnidadId",
            Some("SIN_PRECIO"),
        ),
        (
            json!({"productoUnidadId": BOTELLA}),
            "productoUnidadId",
            Some("UNIDAD_INVALIDA"),
        ),
        (
            json!({"fecha": "2020-01-01"}),
            "productoUnidadId",
            Some("SIN_PRECIO"),
        ),
    ] {
        let d = con(base.clone(), &d);
        let r = a.simular(TENANT_A, d.clone()).await;
        assert_eq!(campos(&r), [campo], "{d}");
        assert_eq!(r.v.get("codigo").and_then(Value::as_str), codigo, "{d}");
        let g = a.codigo(SIMULAR, json!({"d": d})).await;
        assert_eq!(g, codigo.unwrap_or("BAD_USER_INPUT"), "{d}");
    }
    let r = a
        .simular(TENANT_A, con(base.clone(), &json!({"tenantId": TENANT_B})))
        .await;
    assert_eq!(campos(&r), ["tenantId"]);
    // No existe, tampoco en Catálogo.
    let d = con(
        base.clone(),
        &json!({"productoId": nuevo, "productoUnidadId": nuevo}),
    );
    assert_eq!(
        a.simular(TENANT_A, d.clone()).await.estado,
        StatusCode::NOT_FOUND
    );
    assert_eq!(a.codigo(SIMULAR, json!({"d": d})).await, "NOT_FOUND");
    let mal = con(base.clone(), &json!({"productoId": "x"}));
    assert_eq!(a.codigo(SIMULAR, json!({"d": mal})).await, "BAD_USER_INPUT");
    // Los precios de A no existen para B.
    let r = a.simular(TENANT_B, base.clone()).await;
    assert_eq!(r.v["codigo"], "SIN_PRECIO");

    // Dado de baja: no se vende, ni solo ni como parte de un combo.
    let e = evento("catalogo/ejemplos/ProductoDadoDeBaja", TENANT_A, |v| {
        v["data"]["version"] = 9.into();
        v["aggregateversion"] = 9.into();
    });
    aplicar(&a.pool, &Catalogo, &e).await;
    let r = a.simular(TENANT_A, base).await;
    assert_eq!(campos(&r), ["productoId"]);
    assert_eq!(r.v["codigo"], "PRODUCTO_INACTIVO");
    let otro = json!({"productoId": CERVEZA, "productoUnidadId": BOTELLA, "cantidad": "1",
                      "otrosProductoIds": [PAPEL]});
    assert_eq!(
        campos(&a.simular(TENANT_A, otro).await),
        ["otrosProductoIds[0]"]
    );
}

#[tokio::test]
async fn catalogo_caido() {
    let a = app_con(CatalogoFalso::default(), "http://127.0.0.1:1").await;
    let nuevo = Uuid::now_v7();
    let d = json!({"productoId": nuevo, "productoUnidadId": nuevo, "cantidad": "1"});
    let r = a.simular(TENANT_A, d.clone()).await;
    assert_eq!(r.estado, StatusCode::SERVICE_UNAVAILABLE, "{}", r.texto);
    assert_eq!(a.codigo(SIMULAR, json!({"d": d})).await, "UNAVAILABLE");
}

/// Un fallo de la base no sale al cliente, tampoco desde un cargador.
#[tokio::test]
async fn fallo_interno() {
    let a = app().await;
    a.lista(TENANT_A, json!({}), &[(PAPEL, CAJA, "92")]).await;
    let owner = a.owner().await;
    sqlx::query("ALTER TABLE r_productos RENAME TO x")
        .execute(&owner)
        .await
        .unwrap();
    for (consulta, v) in [
        (PRECIOS, unidades([CAJA])),
        (
            PROMOCIONES,
            json!({"r": representaciones("Producto", [PAPEL])}),
        ),
        (
            SIMULAR,
            json!({"d": {"productoId": PAPEL, "productoUnidadId": CAJA, "cantidad": "1"}}),
        ),
    ] {
        let r = a.graphql(TENANT_A, consulta, v).await;
        assert_eq!(r["errors"][0]["message"], "Error interno.", "{r}");
        assert_eq!(r["errors"][0]["extensions"], json!({"code": "INTERNAL"}));
    }
}

#[tokio::test]
async fn seguridad() {
    let a = app().await;
    let ruta = "/api/precios/simular";
    Bateria {
        idp: &a.idp,
        valido: a.idp.usuario(TENANT_A, &["reportes-lectura"]),
        sin_permiso: Some(a.idp.usuario(TENANT_A, &["otro-rol"])),
    }
    .ejecutar(|t| {
        let app = a.rutas.clone();
        async move { llamada_http(&app, Method::POST, ruta, &t, Some(json!({}))).await }
    })
    .await;
    // En GraphQL cada consulta decide, también las entidades. Una cuenta de
    // servicio no es de ninguna empresa.
    let sin_rol = a.idp.firmar(&a.idp.usuario(TENANT_A, &["otro-rol"]));
    let servicio = a.idp.firmar(&a.idp.servicio("svc-ventas"));
    let id = Uuid::now_v7();
    for (consulta, v) in [
        ("{ listasPrecios { id } }", json!({})),
        (
            "query($l: ID!) { itemsLista(listaId: $l) { total } }",
            json!({"l": id}),
        ),
        ("{ promociones { id } }", json!({})),
        ("{ politicaDescuento { rol } }", json!({})),
        (
            SIMULAR,
            json!({"d": {"productoId": id, "productoUnidadId": id, "cantidad": "1"}}),
        ),
        (PRECIOS, unidades([id])),
        (
            PROMOCIONES,
            json!({"r": representaciones("Producto", [id])}),
        ),
    ] {
        for t in [&sin_rol, &servicio] {
            let d = json!({"query": consulta, "variables": v});
            let r = a.enviar_a("/graphql", t, d).await;
            assert_eq!(
                r.v["errors"][0]["extensions"]["code"], "FORBIDDEN",
                "{consulta}: {}",
                r.texto
            );
        }
    }
    let r = llamada_http(&a.rutas, Method::POST, ruta, &servicio, Some(json!({}))).await;
    assert_eq!(r, Resultado::Prohibido);
}
