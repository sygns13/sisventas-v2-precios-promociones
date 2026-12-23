//! NATS detenido: nada se pierde y todo se recupera solo. Usa su propio NATS.
//! También las métricas, que se atan al proveedor global del proceso.
#![allow(clippy::unwrap_used)]

mod comun;

use std::time::Duration;

use comun::{bd, contar_productos, hasta, tenant};
use http::{Request, StatusCode};
use opentelemetry::global;
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use serde_json::json;
use sv_plataforma::{
    auth::{Politica, Verificador, autenticar},
    datos::{self, TxTenant},
    eventos::{
        self, ConexionNats, Consumidor, ErrorManejador, Evento, EventoNuevo, Manejador,
        OpcionesRelay, consumir, correr_relay, encolar,
    },
    salud,
    testkit::{IdpFalso, Nats, TENANT_A},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;
use uuid::Uuid;

struct Guardar;

impl Manejador for Guardar {
    async fn manejar(&self, tx: &mut TxTenant, e: &Evento) -> Result<(), ErrorManejador> {
        sqlx::query("INSERT INTO productos (tenant_id, id, nombre) VALUES ($1, $2, 'x')")
            .bind(tx.tenant().uuid())
            .bind(e.agregado)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nats_detenido_no_pierde_eventos() {
    let exportador = InMemoryMetricExporter::default();
    let metricas = SdkMeterProvider::builder()
        .with_periodic_exporter(exportador.clone())
        .build();
    global::set_meter_provider(metricas.clone());

    let (bd, n) = tokio::join!(bd(), Nats::iniciar());
    let (cr, cc) = (n.conectar().await, n.conectar().await);
    n.crear_streams(&cr, &["caos"]).await;
    let app = bd.pool_app().await;
    let salud = salud::rutas::<()>(
        vec![datos::chequeo(&app), eventos::chequeo(&cr)],
        Duration::from_secs(2),
    );
    let listo = || {
        let r = Request::get("/health/ready")
            .body(axum::body::Body::empty())
            .unwrap();
        let salud = salud.clone();
        async move { salud.oneshot(r).await.unwrap().status() }
    };
    assert_eq!(listo().await, StatusCode::OK);

    let parar = CancellationToken::new();
    let relay = tokio::spawn(correr_relay(
        bd.pool_relay().await,
        cr,
        OpcionesRelay::default(),
        parar.clone(),
    ));
    let consumidor = tokio::spawn(consumir(
        app.clone(),
        cc,
        Consumidor::nuevo("CAOS", "caos"),
        Guardar,
        parar.clone(),
    ));
    let t = tenant(TENANT_A);
    let publicar = |cuantos: usize| {
        let app = app.clone();
        async move {
            for _ in 0..cuantos {
                let mut tx = TxTenant::iniciar(&app, t).await.unwrap();
                let e = EventoNuevo::nuevo(
                    "pe.sisventas.caos.Prueba.v1",
                    Uuid::now_v7(),
                    1,
                    &json!({}),
                )
                .unwrap();
                encolar(&mut tx, e).await.unwrap();
                tx.confirmar().await.unwrap();
            }
        }
    };
    publicar(10).await;
    hasta("10 aplicados", || async {
        contar_productos(&app, t).await == 10
    })
    .await;

    n.detener().await;
    publicar(20).await; // el negocio sigue sin NATS
    hasta("no listo", || async {
        listo().await == StatusCode::SERVICE_UNAVAILABLE
    })
    .await;
    assert_eq!(contar_productos(&app, t).await, 10);

    n.reanudar().await;
    hasta("30 aplicados", || async {
        contar_productos(&app, t).await == 30
    })
    .await;
    hasta("listo", || async { listo().await == StatusCode::OK }).await;

    parar.cancel();
    tokio::time::timeout(Duration::from_secs(5), async {
        relay.await.unwrap();
        consumidor.await.unwrap().unwrap();
    })
    .await
    .unwrap();

    // Un token rechazado, para sv.auth.verificaciones.
    let idp = IdpFalso::iniciar().await;
    let v = Verificador::nuevo(idp.config(Politica::default()))
        .await
        .unwrap();
    let app = axum::Router::new()
        .route("/", axum::routing::get(|| async {}))
        .route_layer(axum::middleware::from_fn_with_state(v, autenticar));
    app.oneshot(Request::get("/").body(axum::body::Body::empty()).unwrap())
        .await
        .unwrap();

    metricas.force_flush().unwrap();
    let texto = format!("{:?}", exportador.get_finished_metrics().unwrap());
    // Mismos nombres que libs-go: los usan los tableros y la alerta de la DLQ,
    // cuyas series nacen en 0 (R101).
    for nombre in [
        "sv.outbox.publicados",
        "sv.outbox.errores",
        "sv.outbox.latencia",
        "sv.eventos.procesados",
        "sv.eventos.dlq",
        "sv.auth.verificaciones",
        "sin_token",
    ] {
        assert!(texto.contains(nombre), "{nombre}");
    }
}

struct SinArreglo;

impl Manejador for SinArreglo {
    async fn manejar(&self, _: &mut TxTenant, _: &Evento) -> Result<(), ErrorManejador> {
        Err(ErrorManejador::Permanente("sin arreglo".into()))
    }
}

/// (entregas hechas, sin responder) del durable.
async fn entregas(c: &ConexionNats, stream: &str, durable: &str) -> (u64, usize) {
    let r: Result<async_nats::jetstream::consumer::PullConsumer, _> =
        c.js.get_consumer_from_stream(durable, stream).await;
    match r {
        Ok(mut x) => {
            let i = x.info().await.unwrap();
            (i.delivered.consumer_sequence, i.num_ack_pending)
        }
        Err(_) => (0, 0),
    }
}

/// Sin DLQ se insiste hasta la última entrega que permite JetStream (la del
/// límite y 3 más); el mensaje no se pierde: sigue en su stream.
#[tokio::test(flavor = "multi_thread")]
async fn dlq_no_disponible() {
    let (bd, n) = tokio::join!(bd(), Nats::iniciar());
    let c = n.conectar().await;
    n.crear_streams(&c, &["sindlq"]).await;
    c.js.delete_stream("DLQ").await.unwrap();
    let app = bd.pool_app().await;
    let parar = CancellationToken::new();
    let _g = parar.clone().drop_guard();
    tokio::spawn(correr_relay(
        bd.pool_relay().await,
        c.clone(),
        OpcionesRelay::default(),
        parar.clone(),
    ));
    let cfg = Consumidor {
        max_entregas: 1,
        esperas: vec![Duration::from_millis(50)],
        ..Consumidor::nuevo("SINDLQ", "sindlq")
    };
    tokio::spawn(consumir(app.clone(), c.clone(), cfg, SinArreglo, parar));

    let mut tx = TxTenant::iniciar(&app, tenant(TENANT_A)).await.unwrap();
    let e = EventoNuevo::nuevo(
        "pe.sisventas.sindlq.Prueba.v1",
        Uuid::now_v7(),
        1,
        &json!({}),
    );
    encolar(&mut tx, e.unwrap()).await.unwrap();
    tx.confirmar().await.unwrap();

    hasta("cuatro entregas y terminado", || async {
        entregas(&c, "SINDLQ", "sindlq").await == (4, 0)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        entregas(&c, "SINDLQ", "sindlq").await,
        (4, 0),
        "no insiste más"
    );
    let info =
        c.js.get_stream("SINDLQ")
            .await
            .unwrap()
            .get_info()
            .await
            .unwrap();
    assert_eq!(info.state.messages, 1);
}
