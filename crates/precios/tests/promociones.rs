//! H-PRE-02 y H-PRE-04 con PostgreSQL: promociones y política de descuento por
//! HTTP, vigencias con el reloj simulado, caché e importes del motor.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

mod comun;

use std::time::Duration as Espera;

use comun::{
    aplicar,
    app::{App, CAJA, CERVEZA, NORTE, PAPEL, PRINCIPAL, R, app, app_con, campos, tenant},
    catalogo::{CatalogoFalso, producto, remotos},
    evento, eventos, filas, hasta, vaciar_outbox,
};
use http::{Method, StatusCode, header};
use precios::{
    condiciones::{CacheCondiciones, Consulta},
    error::Error,
    listas::{self, Autor, resolver},
    promociones::{self, PromocionDatos, Reloj, anunciar_vigencias},
    replicas::{Catalogo, Organizacion},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sv_calculo::{
    CodigoError, DescuentoManual, Documento, Linea, OrigenDescuento, Rechazo, calcular,
};
use sv_plataforma::{
    datos::TxTenant,
    testkit::{Bateria, Resultado, TENANT_A, TENANT_B, llamada_http},
};
use time::{Date, Duration, OffsetDateTime, format_description::well_known::Rfc3339, macros::*};
use tokio_util::sync::CancellationToken;
use uuid::{Uuid, uuid};

const PAPELERIA: Uuid = uuid!("01938f00-0000-7000-8000-0000000c0001");
const BEBIDAS: Uuid = uuid!("01938f00-0000-7000-8000-0000000c0002");
const ANDINA: Uuid = uuid!("01938f00-0000-7000-8000-0000000c0101");
/// Hora simulada: 15/12/2026, 10:00 en Lima.
const T0: OffsetDateTime = datetime!(2026-12-15 15:00 UTC);

fn iso(t: OffsetDateTime) -> String {
    t.format(&Rfc3339).unwrap()
}

/// −5 % en papel, de ayer a mañana, con los cambios de `otros`.
fn datos(otros: Value) -> Value {
    let ahora = OffsetDateTime::now_utc().replace_nanosecond(0).unwrap();
    con(
        json!({
            "nombre": "Papel", "tipo": "PRODUCTO", "regla": {"productoIds": [PAPEL]},
            "beneficio": {"tipo": "PORCENTAJE", "valor": "5"},
            "vigenteDesde": iso(ahora - Duration::days(1)), "vigenteHasta": iso(ahora + Duration::days(1)),
        }),
        otros,
    )
}

/// Como [`datos`], con la vigencia alrededor de [`T0`].
fn en_t0(desde: Duration, hasta: Duration, otros: Value) -> Value {
    con(
        datos(json!({"vigenteDesde": iso(T0 + desde), "vigenteHasta": iso(T0 + hasta)})),
        otros,
    )
}

fn con(mut v: Value, otros: Value) -> Value {
    let Value::Object(otros) = otros else {
        panic!()
    };
    v.as_object_mut().unwrap().extend(otros);
    v
}

fn leer(v: Value) -> PromocionDatos {
    serde_json::from_value(v).unwrap()
}

fn autor(t: Uuid) -> Autor {
    Autor {
        tenant: tenant(t),
        sub: "ana".into(),
    }
}

/// `(evento, estado, versión)` del outbox, que queda vacío.
async fn anuncios(a: &App, t: Uuid) -> Vec<(String, String, i64)> {
    let r = eventos(&a.pool, t)
        .await
        .into_iter()
        .map(|(tipo, d)| {
            (
                tipo,
                d["estado"].as_str().unwrap().to_owned(),
                d["version"].as_i64().unwrap(),
            )
        })
        .collect();
    vaciar_outbox(&a.pool, t).await;
    r
}

fn publicada(version: i64) -> (String, String, i64) {
    ("PromocionPublicada".into(), "ACTIVA".into(), version)
}

fn finalizada(estado: &str, version: i64) -> (String, String, i64) {
    ("PromocionFinalizada".into(), estado.into(), version)
}

/// Una línea por calcular; el precio sale de las listas.
struct L {
    producto: Uuid,
    unidad: Uuid,
    factor: i64,
    cantidad: i64,
    descuento: Option<DescuentoManual>,
    precio: Option<Decimal>,
}

fn linea(producto: Uuid, unidad: Uuid, factor: i64, cantidad: i64) -> L {
    L {
        producto,
        unidad,
        factor,
        cantidad,
        descuento: None,
        precio: None,
    }
}

fn d(s: &str) -> Decimal {
    s.parse().unwrap()
}

/// Qué rol, dónde y cuándo.
#[derive(Clone, Copy)]
struct Donde<'a> {
    rol: &'a str,
    establecimiento: Option<Uuid>,
    fecha: Date,
    ahora: OffsetDateTime,
}

const HOY: Donde = Donde {
    rol: "vendedor",
    establecimiento: Some(PRINCIPAL),
    fecha: date!(2026 - 12 - 15),
    ahora: T0,
};

impl App {
    async fn enviar(&self, m: &str, ruta: &str, cabeceras: &[(&str, &str)], d: Value) -> R {
        self.pedir(TENANT_A, m, ruta, cabeceras, Some(d)).await
    }

    async fn alta(&self, d: Value) -> R {
        let k = Uuid::now_v7().to_string();
        self.enviar("POST", "/promociones", &[("idempotency-key", &k)], d)
            .await
    }

    async fn creada(&self, d: Value) -> String {
        let r = self.alta(d).await;
        assert_eq!(r.estado, StatusCode::CREATED, "{}", r.texto);
        r.v["id"].as_str().unwrap().to_owned()
    }

    async fn put(&self, id: &str, version: i32, d: Value) -> R {
        let v = format!("\"{version}\"");
        self.enviar("PUT", &format!("/promociones/{id}"), &[("if-match", &v)], d)
            .await
    }

    async fn accion(&self, id: &str, accion: &str) -> R {
        let ruta = format!("/promociones/{id}/{accion}");
        self.pedir(TENANT_A, "POST", &ruta, &[], None).await
    }

    /// Crea con la hora simulada.
    async fn crear_en(&self, t: Uuid, ahora: OffsetDateTime, d: Value) -> Uuid {
        // Todos los productos están en la réplica: no se llama a Catálogo.
        let r = remotos("http://127.0.0.1:1").await;
        promociones::crear(&self.pool, &r, &autor(t), leer(d), Reloj::Fijo(ahora))
            .await
            .unwrap()
            .id
    }

    /// Lista "General" sin impuesto, con esos precios.
    async fn general(&self, precios: &[(Uuid, Uuid, &str)]) {
        let r = remotos("http://127.0.0.1:1").await;
        let d = serde_json::from_value(json!({"nombre": "General", "vigenteDesde": "2026-01-01"}));
        let l = listas::crear(&self.pool, &autor(TENANT_A), d.unwrap())
            .await
            .unwrap();
        let items: Vec<Value> = precios
            .iter()
            .map(|(p, u, v)| json!({"productoId": p, "productoUnidadId": u, "valor": v}))
            .collect();
        let items = serde_json::from_value(json!({"items": items})).unwrap();
        listas::guardar_items(&self.pool, &r, &autor(TENANT_A), l.id, items)
            .await
            .unwrap();
    }

    /// Calcula como lo hará `Cotizar`: precios de la lista, condiciones y motor.
    async fn calcular(&self, w: Donde<'_>, lineas: &[L]) -> Result<Documento, Rechazo> {
        let cache = CacheCondiciones::nueva(self.pool.clone());
        self.calcular_con(&cache, w, lineas).await
    }

    async fn calcular_con(
        &self,
        cache: &CacheCondiciones,
        w: Donde<'_>,
        lineas: &[L],
    ) -> Result<Documento, Rechazo> {
        let roles = [w.rol.to_owned()];
        let consulta = Consulta {
            establecimiento: w.establecimiento,
            fecha: w.fecha,
            roles: &roles,
        };
        let c = cache
            .consultar(tenant(TENANT_A), consulta, w.ahora)
            .await
            .unwrap();
        let mut tx = TxTenant::iniciar(&self.pool, tenant(TENANT_A))
            .await
            .unwrap();
        let unidades: Vec<Uuid> = lineas.iter().map(|l| l.unidad).collect();
        let consulta = listas::Consulta {
            establecimiento: w.establecimiento,
            fecha: w.fecha,
            lista: None,
        };
        let precios = resolver(&mut tx, consulta, &unidades).await.unwrap();
        let mut entrada = vec![];
        for (n, l) in lineas.iter().enumerate() {
            let (categoria, marca): (Uuid, Option<Uuid>) =
                sqlx::query_as("SELECT categoria_id, marca_id FROM r_productos WHERE id = $1")
                    .bind(l.producto)
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
            entrada.push(Linea {
                linea_id: n.to_string(),
                producto_id: l.producto.to_string(),
                categoria_id: Some(categoria.to_string()),
                marca_id: marca.map(|m| m.to_string()),
                cantidad: l.cantidad.into(),
                factor: l.factor.into(),
                precio: precios[&l.unidad].clone(),
                precio_manual: l.precio,
                descuento_manual: l.descuento,
                afectacion_igv: "10".into(),
                codigo_tasa: None,
                isc: None,
                icbper: false,
            });
        }
        calcular(&c.contexto(), &entrada)
    }

    /// Descuento de una caja de papel a 100.00.
    async fn descuento(&self, w: Donde<'_>) -> Decimal {
        let r = self.calcular(w, &[linea(PAPEL, CAJA, 10, 1)]).await;
        r.unwrap().lineas[0].descuento
    }
}

/// Error del motor para una sola línea.
fn motivo(r: Result<Documento, Rechazo>) -> CodigoError {
    r.unwrap_err().errores[0].codigo
}

#[tokio::test]
async fn alta_de_promociones() {
    let a = app().await;
    let k = [("idempotency-key", "alta-1")];
    let d = datos(json!({
        "nombre": "  Papel por volumen ", "tipo": "VOLUMEN",
        "regla": {"productoId": PAPEL, "cantidadMinimaBase": "10.0"},
        "beneficio": {"tipo": "PORCENTAJE", "valor": "5.00"},
    }));
    let r = a.enviar("POST", "/promociones", &k, d.clone()).await;
    assert_eq!(r.estado, StatusCode::CREATED, "{}", r.texto);
    let id = r.v["id"].as_str().unwrap().to_owned();
    let espera = json!({
        "id": id, "nombre": "Papel por volumen", "tipo": "VOLUMEN",
        "regla": {"productoId": PAPEL, "cantidadMinimaBase": "10"},
        "beneficio": {"tipo": "PORCENTAJE", "valor": "5"},
        "vigenteDesde": d["vigenteDesde"], "vigenteHasta": d["vigenteHasta"],
        "todosEstablecimientos": true, "establecimientoIds": [], "estado": "ACTIVA", "version": 1,
    });
    assert_eq!(r.v, espera);
    assert_eq!(r.cabeceras[header::ETAG], "\"1\"");
    assert_eq!(
        r.cabeceras[header::LOCATION],
        format!("/api/precios/promociones/{id}")
    );
    // El reintento repite la respuesta: ni otra promoción ni otro evento.
    let r2 = a.enviar("POST", "/promociones", &k, d.clone()).await;
    assert_eq!((r2.estado, r2.v), (r.estado, r.v));
    let r = a.enviar("POST", "/promociones", &[], d).await;
    assert_eq!(r.estado, StatusCode::BAD_REQUEST);
    // El evento lleva lo mismo que la respuesta.
    let e = eventos(&a.pool, TENANT_A).await;
    assert_eq!(e, [("PromocionPublicada".to_owned(), espera)]);
    vaciar_outbox(&a.pool, TENANT_A).await;

    // Todos los tipos. Una programada no se anuncia todavía.
    let futura = iso(OffsetDateTime::now_utc() + Duration::hours(1));
    for (tipo, regla) in [
        (
            "COMBO",
            json!({"productoBeneficiadoId": PAPEL, "requiereProductos": [CERVEZA], "requiereTodos": true}),
        ),
        ("CATEGORIA", json!({"categoriaIds": [PAPELERIA, BEBIDAS]})),
        ("MARCA", json!({"marcaIds": [ANDINA]})),
        ("PRODUCTO", json!({"productoIds": [CERVEZA, PAPEL]})),
    ] {
        let r = a
            .alta(datos(json!({
                "tipo": tipo, "regla": regla, "vigenteDesde": futura, "todosEstablecimientos": false,
                "establecimientoIds": [NORTE, PRINCIPAL], "beneficio": {"tipo": "MONTO_UNITARIO", "valor": "150.25"},
            })))
            .await;
        assert_eq!(r.estado, StatusCode::CREATED, "{}", r.texto);
        assert_eq!(
            (&r.v["regla"], &r.v["estado"]),
            (&regla, &json!("PROGRAMADA"))
        );
        assert_eq!(r.v["establecimientoIds"], json!([PRINCIPAL, NORTE]));
    }
    assert!(anuncios(&a, TENANT_A).await.is_empty());
}

#[tokio::test]
async fn datos_invalidos() {
    let a = app().await;
    let ayer = iso(OffsetDateTime::now_utc() - Duration::hours(1));
    let x = Uuid::now_v7();
    for (d, espera) in [
        (json!({"nombre": " "}), vec!["nombre"]),
        (json!({"empresaId": TENANT_B}), vec!["empresaId"]),
        (json!({"tipo": "3X2"}), vec!["tipo"]),
        (
            json!({"tipo": "MARCA"}),
            vec!["regla.marcaIds", "regla.productoIds"],
        ),
        (
            json!({"regla": {"productoIds": []}}),
            vec!["regla.productoIds"],
        ),
        (json!({"regla": []}), vec!["regla"]),
        (
            json!({"beneficio": {"tipo": "PORCENTAJE"}}),
            vec!["beneficio.valor"],
        ),
        (
            json!({"beneficio": {"tipo": "PORCENTAJE", "valor": "100.01"}}),
            vec!["beneficio.valor"],
        ),
        (
            json!({"beneficio": {"tipo": "MONTO_UNITARIO", "valor": "0"}}),
            vec!["beneficio.valor"],
        ),
        (
            json!({"beneficio": {"tipo": "X", "valor": "-1"}}),
            vec!["beneficio.tipo", "beneficio.valor"],
        ),
        (json!({"vigenteDesde": "2026-01-01"}), vec!["vigenteDesde"]),
        (
            json!({"vigenteHasta": "9999-12-31T23:59:59-05:00"}),
            vec!["vigenteHasta"],
        ),
        (
            json!({"vigenteDesde": "2100-01-01T00:00:00Z"}),
            vec!["vigenteHasta"],
        ),
        // Nacería vencida.
        (json!({"vigenteHasta": ayer}), vec!["vigenteHasta"]),
        (
            json!({"establecimientoIds": [NORTE]}),
            vec!["establecimientoIds"],
        ),
        (
            json!({"todosEstablecimientos": false}),
            vec!["establecimientoIds"],
        ),
        (
            json!({"todosEstablecimientos": false, "establecimientoIds": [x]}),
            vec!["establecimientoIds"],
        ),
        // Lo que menciona la regla debe existir y ser de su clase.
        (
            json!({"tipo": "CATEGORIA", "regla": {"categoriaIds": [PAPELERIA, ANDINA]}}),
            vec!["regla.categoriaIds[1]"],
        ),
        (
            json!({"tipo": "MARCA", "regla": {"marcaIds": [x]}}),
            vec!["regla.marcaIds[0]"],
        ),
        (
            json!({"regla": {"productoIds": [x, PAPEL]}}),
            vec!["regla.productoIds[0]"],
        ),
        (
            json!({"tipo": "COMBO", "regla": {"productoBeneficiadoId": x, "requiereProductos": [PAPEL], "requiereTodos": false}}),
            vec!["regla.productoBeneficiadoId"],
        ),
        (
            json!({"tipo": "COMBO", "regla": {"productoBeneficiadoId": PAPEL, "requiereProductos": [CERVEZA, PAPEL], "requiereTodos": false}}),
            vec!["regla.requiereProductos"],
        ),
    ] {
        let r = a.alta(datos(d.clone())).await;
        assert_eq!(campos(&r), espera, "{d}");
    }
    assert!(
        filas(&a.pool, TENANT_A, "promociones", "id")
            .await
            .is_empty()
    );
}

/// Un producto que no llegó por eventos se pide a Catálogo.
#[tokio::test]
async fn producto_que_aun_no_llego() {
    let a = app().await;
    let p = Uuid::now_v7();
    let nuevo = producto(p, Uuid::now_v7(), Uuid::now_v7(), "6");
    a.catalogo.productos.lock().unwrap().push((TENANT_A, nuevo));
    a.creada(datos(json!({"regla": {"productoIds": [PAPEL, p]}})))
        .await;
    assert_eq!(a.catalogo.pedidos.lock().unwrap()[0].ids, [p.to_string()]);
    // Ya en la réplica, no se vuelve a pedir.
    a.creada(datos(json!({"regla": {"productoIds": [p]}})))
        .await;
    assert_eq!(a.catalogo.pedidos.lock().unwrap().len(), 1);

    let a = app_con(CatalogoFalso::default(), "http://127.0.0.1:1").await;
    let r = a.alta(datos(json!({"regla": {"productoIds": [p]}}))).await;
    assert_eq!(r.estado, StatusCode::SERVICE_UNAVAILABLE, "{}", r.texto);
    a.creada(datos(json!({}))).await;
}

#[tokio::test]
async fn modificar_una_promocion() {
    let a = app().await;
    let id = a.creada(datos(json!({}))).await;
    vaciar_outbox(&a.pool, TENANT_A).await;
    let ruta = format!("/promociones/{id}");
    let r = a.enviar("PUT", &ruta, &[], datos(json!({}))).await;
    assert_eq!(r.estado, StatusCode::BAD_REQUEST);
    let r = a.put(&id, 2, datos(json!({}))).await;
    assert_eq!(r.estado, StatusCode::PRECONDITION_FAILED);
    let r = a
        .put(&Uuid::now_v7().to_string(), 1, datos(json!({})))
        .await;
    assert_eq!(r.estado, StatusCode::NOT_FOUND);

    // Sigue activa: se vuelve a publicar completa.
    let d = datos(json!({
        "nombre": "Andina", "tipo": "MARCA", "regla": {"marcaIds": [ANDINA]}, "todosEstablecimientos": false,
        "establecimientoIds": [NORTE],
    }));
    let r = a.put(&id, 1, d).await;
    assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
    assert_eq!(r.cabeceras[header::ETAG], "\"2\"");
    let e = eventos(&a.pool, TENANT_A).await;
    assert_eq!(e, [("PromocionPublicada".to_owned(), r.v)]);
    vaciar_outbox(&a.pool, TENANT_A).await;

    // Lo ya asignado se conserva aunque se desactive; lo nuevo, no.
    let baja = evento(
        "catalogo/ejemplos/ReferenciaCatalogoActualizada",
        TENANT_A,
        |v| {
            v["data"] = json!({"tipo": "MARCA", "id": ANDINA, "nombre": "Andina", "activo": false, "version": 9});
        },
    );
    aplicar(&a.pool, &Catalogo, &baja).await;
    let marca = json!({"tipo": "MARCA", "regla": {"marcaIds": [ANDINA]}});
    assert_eq!(
        a.put(&id, 2, datos(marca.clone())).await.estado,
        StatusCode::OK
    );
    assert_eq!(campos(&a.alta(datos(marca)).await), ["regla.marcaIds[0]"]);
    assert_eq!(anuncios(&a, TENANT_A).await, [publicada(3)]);

    // Activa: no pasa a futura. Acortarla hasta el pasado la termina.
    let ahora = OffsetDateTime::now_utc();
    let futura = json!({"vigenteDesde": iso(ahora + Duration::hours(1))});
    assert_eq!(
        campos(&a.put(&id, 3, datos(futura.clone())).await),
        ["vigenteDesde"]
    );
    let corta = json!({"vigenteHasta": iso(ahora - Duration::hours(1))});
    let r = a.put(&id, 3, datos(corta)).await;
    assert_eq!(r.v["estado"], "VENCIDA");
    assert_eq!(anuncios(&a, TENANT_A).await, [finalizada("VENCIDA", 4)]);
    // Vencida: se puede extender o reprogramar.
    assert_eq!(a.put(&id, 4, datos(futura)).await.v["estado"], "PROGRAMADA");
    assert!(anuncios(&a, TENANT_A).await.is_empty());
    assert_eq!(a.put(&id, 5, datos(json!({}))).await.v["estado"], "ACTIVA");
    assert_eq!(anuncios(&a, TENANT_A).await, [publicada(6)]);
}

#[tokio::test]
async fn pausar_y_reanudar() {
    let a = app().await;
    let id = a.creada(datos(json!({}))).await;
    for (accion, espera) in [
        ("pausar", vec![publicada(1), finalizada("PAUSADA", 2)]),
        ("pausar", vec![]),
        ("reanudar", vec![publicada(3)]),
        ("reanudar", vec![]),
        ("pausar", vec![finalizada("PAUSADA", 4)]),
    ] {
        let r = a.accion(&id, accion).await;
        assert_eq!(r.estado, StatusCode::NO_CONTENT, "{}", r.texto);
        assert_eq!(anuncios(&a, TENANT_A).await, espera, "{accion}");
    }
    // Modificarla conserva la pausa.
    let r = a.put(&id, 4, datos(json!({"nombre": "Otra"}))).await;
    assert_eq!(r.v["estado"], "PAUSADA");
    // Una programada se pausa sin anunciarla.
    let futura = iso(OffsetDateTime::now_utc() + Duration::hours(1));
    let otra = a.creada(datos(json!({"vigenteDesde": futura}))).await;
    a.accion(&otra, "pausar").await;
    a.accion(&otra, "reanudar").await;
    assert!(anuncios(&a, TENANT_A).await.is_empty());
    // Vencida: ni lo uno ni lo otro.
    let ayer = iso(OffsetDateTime::now_utc() - Duration::hours(1));
    a.put(&id, 5, datos(json!({"vigenteHasta": ayer}))).await;
    for accion in ["pausar", "reanudar"] {
        assert_eq!(campos(&a.accion(&id, accion).await), ["vigenteHasta"]);
    }
    let r = a.accion(&Uuid::now_v7().to_string(), "pausar").await;
    assert_eq!(r.estado, StatusCode::NOT_FOUND);
}

/// El job anuncia el inicio y el fin una sola vez, aunque corran varios.
#[tokio::test]
async fn vigencias_con_el_reloj_simulado() {
    let a = app().await;
    let h = Duration::hours;
    for t in [TENANT_A, TENANT_B] {
        a.crear_en(t, T0, en_t0(h(1), h(2), json!({}))).await;
    }
    // Una pausada no se anuncia.
    let pausada = a.crear_en(TENANT_A, T0, en_t0(h(1), h(2), json!({}))).await;
    let en = |t| Reloj::Fijo(T0 + t);
    let autor_a = autor(TENANT_A);
    promociones::pausar(&a.pool, &autor_a, pausada, true, en(h(0)))
        .await
        .unwrap();
    let us = Duration::microseconds(1);
    for (cuando, espera) in [
        (h(0), vec![]),
        (h(1) - us, vec![]),
        (h(1), vec![publicada(2)]),
        (h(2) - us, vec![]),
        (h(2), vec![finalizada("VENCIDA", 3)]),
        (h(3), vec![]),
    ] {
        // Cuatro instancias a la vez y luego otra: cada empresa, una vez.
        let r =
            futures_util::future::join_all((0..4).map(|_| anunciar_vigencias(&a.pool, en(cuando))))
                .await;
        let total: usize = r.into_iter().map(Result::unwrap).sum();
        let resto = anunciar_vigencias(&a.pool, en(cuando)).await.unwrap();
        assert_eq!(total + resto, 2 * espera.len(), "{cuando}");
        for t in [TENANT_A, TENANT_B] {
            assert_eq!(anuncios(&a, t).await, espera, "{cuando}");
        }
    }
}

/// Un comando que llega antes que el job anuncia primero lo pendiente.
#[tokio::test]
async fn comando_antes_que_el_job() {
    let a = app().await;
    let h = Duration::hours;
    let r = remotos("http://127.0.0.1:1").await;
    let quien = autor(TENANT_A);
    let id = a.crear_en(TENANT_A, T0, en_t0(h(1), h(3), json!({}))).await;
    promociones::pausar(&a.pool, &quien, id, true, Reloj::Fijo(T0 + h(2)))
        .await
        .unwrap();
    assert_eq!(
        anuncios(&a, TENANT_A).await,
        [publicada(2), finalizada("PAUSADA", 3)]
    );
    promociones::pausar(&a.pool, &quien, id, false, Reloj::Fijo(T0 + h(2)))
        .await
        .unwrap();
    vaciar_outbox(&a.pool, TENANT_A).await;
    // Venció sin que el job lo anunciara y se reprograma, con su última versión.
    let d = leer(en_t0(h(5), h(6), json!({})));
    let p = promociones::modificar(&a.pool, &r, &quien, (id, 4), d, Reloj::Fijo(T0 + h(4)))
        .await
        .unwrap();
    assert_eq!(p.version, 6);
    assert_eq!(anuncios(&a, TENANT_A).await, [finalizada("VENCIDA", 5)]);
    // Si el comando falla, no queda nada a medias.
    let d = leer(en_t0(h(9), h(10), json!({})));
    let e = promociones::modificar(&a.pool, &r, &quien, (id, 6), d, Reloj::Fijo(T0 + h(5)))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Validacion(_)), "{e}");
    assert!(anuncios(&a, TENANT_A).await.is_empty());
    assert_eq!(
        anunciar_vigencias(&a.pool, Reloj::Fijo(T0 + h(5)))
            .await
            .unwrap(),
        1
    );
}

/// Los dos ejemplos del diseño, con los importes de su simulador.
#[tokio::test]
async fn ejemplos_del_diseno() {
    let a = app().await;
    let [silla, toner, us, ut] = [(); 4].map(|()| Uuid::now_v7());
    a.catalogo.productos.lock().unwrap().extend([
        (TENANT_A, producto(silla, us, Uuid::now_v7(), "2")),
        (TENANT_A, producto(toner, ut, Uuid::now_v7(), "2")),
    ]);
    // «Volumen ≥ 10 cajas · −5 %»: la caja tiene 10 unidades base.
    a.creada(datos(json!({
        "tipo": "VOLUMEN", "regla": {"productoId": PAPEL, "cantidadMinimaBase": "100"},
        "vigenteDesde": "2026-11-01T05:00:00Z", "vigenteHasta": "2098-01-01T05:00:00Z",
    })))
    .await;
    // «Combo oficina · −10 %» en la silla, si el pedido incluye tóner.
    a.creada(datos(json!({
        "tipo": "COMBO", "beneficio": {"tipo": "PORCENTAJE", "valor": "10"},
        "regla": {"productoBeneficiadoId": silla, "requiereProductos": [toner], "requiereTodos": false},
        "vigenteDesde": "2026-11-01T05:00:00Z", "vigenteHasta": "2098-02-01T05:00:00Z",
    })))
    .await;
    a.general(&[(PAPEL, CAJA, "92"), (silla, us, "389"), (toner, ut, "145")])
        .await;
    let importes = async |lineas: &[L]| {
        let doc = a.calcular(HOY, lineas).await.unwrap();
        let l = &doc.lineas[0];
        [l.descuento, l.base_imponible, l.igv, l.total].map(|d| d.to_string())
    };
    let cajas = |n| [linea(PAPEL, CAJA, 10, n)];
    assert_eq!(
        importes(&cajas(10)).await,
        ["46.00", "874.00", "157.32", "1031.32"]
    );
    assert_eq!(
        importes(&cajas(9)).await,
        ["0.00", "828.00", "149.04", "977.04"]
    );
    let sillas = linea(silla, us, 1, 2);
    assert_eq!(
        importes(&[sillas, linea(toner, ut, 1, 1)]).await,
        ["77.80", "700.20", "126.04", "826.24"]
    );
    assert_eq!(
        importes(&[linea(silla, us, 1, 2)]).await,
        ["0.00", "778.00", "140.04", "918.04"]
    );
}

/// No se acumulan: gana la de mayor importe; si empatan, la que vence antes y
/// luego la más antigua.
#[tokio::test]
async fn gana_una_sola_promocion() {
    let a = app().await;
    a.general(&[(PAPEL, CAJA, "100")]).await;
    let dias = Duration::days;
    let gana = async || {
        let r = a.calcular(HOY, &[linea(PAPEL, CAJA, 10, 1)]).await.unwrap();
        let l = &r.lineas[0];
        assert_eq!(l.origen_descuento, OrigenDescuento::Promocion);
        (l.promocion_id.clone().unwrap(), l.descuento)
    };
    let crear = async |hasta, otros| {
        a.crear_en(TENANT_A, T0, en_t0(dias(-1), hasta, otros))
            .await
            .to_string()
    };
    let cinco = crear(dias(9), json!({})).await;
    assert_eq!(gana().await, (cinco, d("5.00")));
    // 0.80 por unidad base × 10 = 8.00 > 5 %.
    let monto = json!({"beneficio": {"tipo": "MONTO_UNITARIO", "valor": "0.8"}});
    let ocho = crear(dias(9), monto).await;
    assert_eq!(gana().await, (ocho, d("8.00")));
    let ocho_porciento = |x: Value| {
        con(
            json!({"beneficio": {"tipo": "PORCENTAJE", "valor": "8"}}),
            x,
        )
    };
    let categoria = json!({"tipo": "CATEGORIA", "regla": {"categoriaIds": [PAPELERIA]}});
    let antes = crear(dias(5), ocho_porciento(categoria)).await;
    assert_eq!(gana().await, (antes.clone(), d("8.00")), "vence antes");
    let marca = json!({"tipo": "MARCA", "regla": {"marcaIds": [ANDINA]}});
    crear(dias(5), ocho_porciento(marca)).await;
    assert_eq!(gana().await, (antes, d("8.00")), "la más antigua");
}

/// Vigencia, pausa, establecimientos, módulo y empresa deciden qué se aplica.
#[tokio::test]
async fn que_promociones_rigen() {
    let a = app().await;
    a.general(&[(PAPEL, CAJA, "100")]).await;
    let dias = Duration::days;
    let (cinco, nada) = (d("5.00"), d("0.00"));
    // Otra empresa, con el mismo producto.
    a.crear_en(TENANT_B, T0, en_t0(dias(-9), dias(9), json!({})))
        .await;
    assert_eq!(a.descuento(HOY).await, nada);

    let solo = json!({"todosEstablecimientos": false, "establecimientoIds": [NORTE]});
    // De las 10:00 a las 12:00 en Lima.
    let h = Duration::hours;
    let id = a.crear_en(TENANT_A, T0, en_t0(h(0), h(2), solo)).await;
    let norte = Donde {
        establecimiento: Some(NORTE),
        ..HOY
    };
    assert_eq!(a.descuento(norte).await, cinco);
    assert_eq!(a.descuento(HOY).await, nada, "otro establecimiento");
    let sin = Donde {
        establecimiento: None,
        ..HOY
    };
    assert_eq!(a.descuento(sin).await, nada, "sin establecimiento");
    let us = Duration::microseconds(1);
    for (ahora, espera) in [(-us, nada), (h(2) - us, cinco), (h(2), nada)] {
        let w = Donde {
            ahora: T0 + ahora,
            ..norte
        };
        assert_eq!(a.descuento(w).await, espera, "{ahora}");
    }
    // Con otra fecha, basta que rija en algún momento de ese día de Lima.
    for (ahora, fecha, espera) in [
        (dias(1), date!(2026 - 12 - 15), cinco),
        (dias(1), date!(2026 - 12 - 14), nada),
        (dias(-1), date!(2026 - 12 - 15), cinco),
        (dias(-1), date!(2026 - 12 - 16), nada),
        // Más antigua que lo que guarda la caché.
        (dias(200), date!(2026 - 12 - 15), cinco),
    ] {
        let w = Donde {
            ahora: T0 + ahora,
            fecha,
            ..norte
        };
        assert_eq!(a.descuento(w).await, espera, "{ahora} {fecha}");
    }
    promociones::pausar(&a.pool, &autor(TENANT_A), id, true, Reloj::Fijo(T0))
        .await
        .unwrap();
    assert_eq!(a.descuento(norte).await, nada, "pausada");
    promociones::pausar(&a.pool, &autor(TENANT_A), id, false, Reloj::Fijo(T0))
        .await
        .unwrap();

    // Módulo PROMOCIONES apagado (ADR-014) y encendido otra vez.
    for (version, encendido, espera) in [(8, false, nada), (9, true, cinco)] {
        modulo(&a, version, encendido).await;
        assert_eq!(a.descuento(norte).await, espera, "módulo {encendido}");
    }
    // Sin réplica del módulo no se aplican.
    let mut tx = TxTenant::iniciar(&a.pool, tenant(TENANT_A)).await.unwrap();
    sqlx::query("DELETE FROM r_tenant")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.confirmar().await.unwrap();
    assert_eq!(a.descuento(norte).await, nada, "sin réplica");
}

async fn modulo(a: &App, version: i32, encendido: bool) {
    let e = evento(
        "organizacion/ejemplos/ModulosEmpresaActualizados",
        TENANT_A,
        |v| {
            v["data"]["modulos"]["promociones"] = encendido.into();
            v["data"]["modulos"]["version"] = version.into();
            v["aggregateversion"] = version.into();
        },
    );
    aplicar(&a.pool, &Organizacion, &e).await;
}

/// H-PRE-04: tope por rol, el mayor entre promoción y manual, y precio manual.
#[tokio::test]
async fn descuento_y_precio_manual() {
    let a = app().await;
    a.general(&[(PAPEL, CAJA, "100")]).await;
    let pct = |v: &str| Some(DescuentoManual::Porcentaje(d(v)));
    let monto = |v: &str| Some(DescuentoManual::Monto(d(v)));
    let cotizar = async |rol, descuento| {
        let l = L {
            descuento,
            ..linea(PAPEL, CAJA, 10, 1)
        };
        a.calcular(Donde { rol, ..HOY }, &[l]).await
    };
    // Topes iniciales: vendedor y cajero 10 %; owner y admin, sin tope.
    for rol in ["vendedor", "cajero"] {
        for (descuento, espera) in [(pct("10"), "10.00"), (monto("10"), "10.00")] {
            let r = cotizar(rol, descuento).await.unwrap();
            assert_eq!(r.lineas[0].descuento, d(espera));
            assert_eq!(r.lineas[0].origen_descuento, OrigenDescuento::Manual);
        }
        for descuento in [pct("10.01"), monto("10.01")] {
            let e = motivo(cotizar(rol, descuento).await);
            assert_eq!(e, CodigoError::DescuentoSuperaTope, "{rol}");
        }
    }
    for rol in ["empresa-owner", "empresa-admin"] {
        let r = cotizar(rol, pct("100")).await.unwrap();
        assert_eq!(r.totales.total, d("0.00"));
        // Escenario 5 de T1 (DES-05): el legado aceptaba 150 %.
        for descuento in [pct("150"), monto("100.01")] {
            let e = motivo(cotizar(rol, descuento).await);
            assert_eq!(e, CodigoError::DescuentoSuperaLinea, "{rol}");
        }
    }
    // Un rol que no vende no da descuento.
    let e = motivo(cotizar("almacenero", pct("1")).await);
    assert_eq!(e, CodigoError::DescuentoSuperaTope);

    // Con una promoción del 5 %: gana el mayor (R421) y el tope se valida igual (R430).
    a.crear_en(
        TENANT_A,
        T0,
        en_t0(Duration::days(-1), Duration::days(1), json!({})),
    )
    .await;
    for (descuento, espera, origen) in [
        (pct("4"), "5.00", OrigenDescuento::Promocion),
        (pct("5"), "5.00", OrigenDescuento::Promocion),
        (pct("6"), "6.00", OrigenDescuento::Manual),
    ] {
        let r = cotizar("vendedor", descuento).await.unwrap();
        assert_eq!(
            (r.lineas[0].descuento, r.lineas[0].origen_descuento),
            (d(espera), origen)
        );
        assert!(!r.lineas[0].precio_manual);
    }
    // Precio manual, ya autorizado por Ventas: marca la línea y lleva la promoción (R431).
    let l = L {
        precio: Some(d("80")),
        ..linea(PAPEL, CAJA, 10, 1)
    };
    let r = a.calcular(HOY, &[l]).await.unwrap();
    let l = &r.lineas[0];
    assert!(l.precio_manual);
    assert_eq!((l.descuento, l.base_imponible), (d("4.00"), d("76.00")));
}

#[tokio::test]
async fn politica_de_descuento() {
    let a = app().await;
    let guardar = async |t, topes: Value| {
        let d = Some(json!({ "topes": topes }));
        a.pedir(t, "PUT", "/politica-descuento", &[], d).await
    };
    for (topes, espera) in [
        (
            json!([{"rol": "vendedor"}]),
            vec!["topes[0].topePorcentaje"],
        ),
        (
            json!([{"rol": "vendedor", "topePorcentaje": 10}]),
            vec!["topes[0].topePorcentaje"],
        ),
        (
            json!([{"rol": "platform-admin", "topePorcentaje": null}, {"rol": "cajero", "topePorcentaje": "100.01"}]),
            vec!["topes[0].rol", "topes[1].topePorcentaje"],
        ),
        (
            json!([{"rol": "cajero", "topePorcentaje": "1"}, {"rol": "cajero", "topePorcentaje": "2"}]),
            vec!["topes[1].rol"],
        ),
    ] {
        assert_eq!(
            campos(&guardar(TENANT_A, topes.clone()).await),
            espera,
            "{topes}"
        );
    }
    assert!(
        filas(&a.pool, TENANT_A, "politica_descuento", "rol")
            .await
            .is_empty()
    );
    let politica = |vendedor: Value, cajero: Value| {
        let t = |rol: &str, v: Value| json!({"rol": rol, "topePorcentaje": v});
        json!({"topes": [t("empresa-owner", Value::Null), t("empresa-admin", Value::Null), t("vendedor", vendedor),
                         t("cajero", cajero), t("almacenero", Value::Null), t("reportes-lectura", Value::Null)]})
    };
    let r = guardar(
        TENANT_A,
        json!([{"rol": "cajero", "topePorcentaje": "15.50"}, {"rol": "vendedor", "topePorcentaje": "0"}]),
    )
    .await;
    assert_eq!(r.estado, StatusCode::OK, "{}", r.texto);
    assert_eq!(r.v, politica(json!("0"), json!("15.5")));
    // Reemplaza todo: el ausente queda sin tope, no con el inicial.
    let r = guardar(TENANT_A, json!([{"rol": "cajero", "topePorcentaje": "20"}])).await;
    assert_eq!(r.v, politica(Value::Null, json!("20")));
    let r = guardar(TENANT_A, json!([])).await;
    assert_eq!(r.v, politica(Value::Null, Value::Null));
    // La otra empresa sigue con los iniciales.
    assert!(
        filas(&a.pool, TENANT_B, "politica_descuento", "rol")
            .await
            .is_empty()
    );
}

/// Lo guardado se usa hasta que la base avisa de un cambio.
#[tokio::test]
async fn cache_invalidada_por_evento() {
    let a = app().await;
    a.general(&[(PAPEL, CAJA, "100")]).await;
    let (sin_avisos, cache) = (
        CacheCondiciones::nueva(a.pool.clone()),
        CacheCondiciones::nueva(a.pool.clone()),
    );
    let parar = CancellationToken::new();
    let avisos = a.pool_de_avisos().await;
    let tarea = tokio::spawn({
        let (cache, parar) = (cache.clone(), parar.clone());
        async move { cache.escuchar(avisos, parar).await }
    });
    let ver = async |c: &CacheCondiciones| {
        let l = L {
            descuento: Some(DescuentoManual::Porcentaje(d("4"))),
            ..linea(PAPEL, CAJA, 10, 1)
        };
        a.calcular_con(c, HOY, &[l])
            .await
            .map(|r| r.lineas[0].descuento)
            .map_err(|e| e.errores[0].codigo)
    };
    // Espera a que escuche: hasta entonces un cambio podría pasar inadvertido.
    hasta("LISTEN activo", || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE 'LISTEN%'",
        )
        .fetch_one(&a.pool)
        .await
        .unwrap()
            > 0
    })
    .await;
    let cuatro = Ok(d("4.00"));
    assert_eq!(
        (ver(&sin_avisos).await, ver(&cache).await),
        (cuatro, cuatro)
    );

    // Promoción nueva, pausa, módulo y política: cada cambio llega solo.
    let id = a
        .crear_en(
            TENANT_A,
            T0,
            en_t0(Duration::days(-1), Duration::days(1), json!({})),
        )
        .await;
    let llega = async |espera: Result<Decimal, CodigoError>| {
        hasta("cambio en la caché", || async {
            ver(&cache).await == espera
        })
        .await;
    };
    llega(Ok(d("5.00"))).await;
    promociones::pausar(&a.pool, &autor(TENANT_A), id, true, Reloj::Fijo(T0))
        .await
        .unwrap();
    llega(cuatro).await;
    promociones::pausar(&a.pool, &autor(TENANT_A), id, false, Reloj::Fijo(T0))
        .await
        .unwrap();
    llega(Ok(d("5.00"))).await;
    modulo(&a, 8, false).await;
    llega(cuatro).await;
    let tope = json!({"topes": [{"rol": "vendedor", "topePorcentaje": "3"}]});
    a.enviar("PUT", "/politica-descuento", &[], tope).await;
    llega(Err(CodigoError::DescuentoSuperaTope)).await;
    // Sin avisos sigue lo guardado: los cambios de arriba no vencieron por tiempo.
    assert_eq!(ver(&sin_avisos).await, cuatro);
    parar.cancel();
    tokio::time::timeout(Espera::from_secs(5), tarea)
        .await
        .unwrap()
        .unwrap();
}

/// IDOR: lo de otra empresa no existe.
#[tokio::test]
async fn aislamiento_entre_empresas() {
    let a = app().await;
    let id = a.creada(datos(json!({}))).await;
    let antes = filas(&a.pool, TENANT_A, "promociones", "id").await;
    for (m, ruta, cuerpo) in [
        ("PUT", format!("/promociones/{id}"), Some(datos(json!({})))),
        ("POST", format!("/promociones/{id}/pausar"), None),
        ("POST", format!("/promociones/{id}/reanudar"), None),
    ] {
        let r = a
            .pedir(TENANT_B, m, &ruta, &[("if-match", "\"1\"")], cuerpo)
            .await;
        assert_eq!(r.estado, StatusCode::NOT_FOUND, "{m} {ruta}");
    }
    assert_eq!(antes, filas(&a.pool, TENANT_A, "promociones", "id").await);
}

#[tokio::test]
async fn seguridad_del_rest() {
    let a = app().await;
    let id = a.creada(datos(json!({}))).await;
    // La batería rota la clave del IdP: va una ruta tras otra.
    for (m, ruta, rol, sin) in [
        (
            Method::POST,
            "/promociones".to_owned(),
            "empresa-admin",
            "vendedor",
        ),
        (
            Method::PUT,
            format!("/promociones/{id}"),
            "empresa-owner",
            "almacenero",
        ),
        (
            Method::POST,
            format!("/promociones/{id}/pausar"),
            "empresa-admin",
            "cajero",
        ),
        (
            Method::POST,
            format!("/promociones/{id}/reanudar"),
            "empresa-admin",
            "reportes-lectura",
        ),
        (
            Method::PUT,
            "/politica-descuento".to_owned(),
            "empresa-owner",
            "vendedor",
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
    let t = a.idp.firmar(&a.idp.servicio("svc-ventas"));
    let ruta = "/api/precios/politica-descuento";
    let r = llamada_http(&a.rutas, Method::PUT, ruta, &t, Some(json!({"topes": []}))).await;
    assert_eq!(r, Resultado::Prohibido);
}

/// R478: todas las de la empresa, con su estado y versión. `eventos` valida cada
/// página contra el contrato.
#[tokio::test]
async fn snapshot_con_promociones() {
    let a = app().await;
    let ahora = OffsetDateTime::now_utc().replace_nanosecond(0).unwrap();
    let antes = ahora - Duration::days(10);
    let vigencia = |desde: OffsetDateTime, hasta: OffsetDateTime| {
        datos(json!({"vigenteDesde": iso(desde), "vigenteHasta": iso(hasta)}))
    };
    let vencida = a
        .crear_en(TENANT_A, antes, vigencia(antes, antes + Duration::days(1)))
        .await;
    let activa = a.creada(datos(json!({"nombre": "Activa"}))).await;
    let manana = ahora + Duration::days(1);
    let programada = a.creada(vigencia(manana, manana + Duration::days(1))).await;
    let pausada = a
        .creada(datos(json!({
            "tipo": "COMBO", "todosEstablecimientos": false, "establecimientoIds": [NORTE],
            "regla": {"productoBeneficiadoId": PAPEL, "requiereProductos": [CERVEZA], "requiereTodos": false},
        })))
        .await;
    a.accion(&pausada, "pausar").await;
    a.crear_en(TENANT_B, ahora, datos(json!({}))).await;
    vaciar_outbox(&a.pool, TENANT_A).await;

    let n = listas::solicitar_snapshots(&a.pool, &[TENANT_A]).await;
    assert_eq!(n.unwrap(), 1);
    let e = eventos(&a.pool, TENANT_A).await;
    let [(tipo, d)] = e.as_slice() else {
        panic!("{e:?}")
    };
    assert_eq!(tipo, "PreciosSnapshot");
    let r: Vec<(&str, &str, i64)> = d["promociones"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["id"].as_str().unwrap(),
                p["estado"].as_str().unwrap(),
                p["version"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        r,
        [
            (vencida.to_string().as_str(), "VENCIDA", 1),
            (activa.as_str(), "ACTIVA", 1),
            (programada.as_str(), "PROGRAMADA", 1),
            (pausada.as_str(), "PAUSADA", 2),
        ]
    );
    let p = &d["promociones"][3];
    assert_eq!(p["establecimientoIds"], json!([NORTE]));
    assert_eq!(p["regla"]["requiereProductos"], json!([CERVEZA]));
}
