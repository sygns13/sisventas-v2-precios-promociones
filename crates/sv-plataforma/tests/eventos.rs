//! Outbox → relay → JetStream → consumidor, con PostgreSQL y NATS reales.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::type_complexity
)]

mod comun;

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use async_nats::jetstream::{Message, consumer::pull};
use comun::{bd, contar_productos, hasta, tenant};
use futures_util::StreamExt as _;
use serde_json::{Value, json};
use sqlx::PgPool;
use sv_plataforma::{
    datos::TxTenant,
    eventos::{
        CABECERA_DLQ_ENTREGAS, CABECERA_DLQ_MOTIVO, CABECERA_DLQ_SUBJECT, ConexionNats, Consumidor,
        ErrorEncolar, ErrorManejador, Evento, EventoNuevo, Manejador, OpcionesRelay, consumir,
        correr_relay, encolar, encolar_lote, subject_dlq,
    },
    testkit::{TENANT_A, TENANT_B, nats},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio_util::sync::{CancellationToken, DropGuard};
use uuid::Uuid;

fn ping(ctx: &str, mensaje: &str) -> EventoNuevo {
    let id = Uuid::now_v7();
    let hora = OffsetDateTime::now_utc().format(&Rfc3339).unwrap();
    EventoNuevo::nuevo(
        &format!("pe.sisventas.{ctx}.PingRegistrado.v1"),
        id,
        1,
        &json!({"pingId": id, "mensaje": mensaje, "registradoEn": hora}),
    )
    .unwrap()
}

async fn publicar(pool: &PgPool, t: Uuid, eventos: Vec<EventoNuevo>) -> Vec<Evento> {
    let mut tx = TxTenant::iniciar(pool, tenant(t)).await.unwrap();
    let r = encolar_lote(&mut tx, eventos).await.unwrap();
    tx.confirmar().await.unwrap();
    r
}

fn relay(pool: PgPool, c: &ConexionNats, op: OpcionesRelay) -> DropGuard {
    let parar = CancellationToken::new();
    tokio::spawn(correr_relay(pool, c.clone(), op, parar.clone()));
    parar.drop_guard()
}

async fn pendientes(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM outbox WHERE publicado_en IS NULL")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Los primeros `n` mensajes de un stream, en orden.
async fn mensajes(c: &ConexionNats, stream: &str, subject: &str, n: usize) -> Vec<Message> {
    let cfg = pull::Config {
        filter_subject: subject.into(),
        ..Default::default()
    };
    let consumidor = c.js.create_consumer_on_stream(cfg, stream).await.unwrap();
    let m = consumidor.messages().await.unwrap().take(n);
    tokio::time::timeout(Duration::from_secs(30), m.map(Result::unwrap).collect())
        .await
        .unwrap()
}

/// Validador del JSON Schema de `contratos/eventos`, con `format` activo.
fn esquema_de_ping() -> jsonschema::Validator {
    struct Copia;
    impl jsonschema::Retrieve for Copia {
        fn retrieve(
            &self,
            uri: &jsonschema::Uri<String>,
        ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
            assert!(
                uri.as_str().ends_with("/_comun/sobre.v1.schema.json"),
                "{uri}"
            );
            Ok(serde_json::from_str(include_str!(
                "../../../contratos/eventos/_comun/sobre.v1.schema.json"
            ))?)
        }
    }
    let esquema: Value = serde_json::from_str(include_str!(
        "../../../contratos/eventos/ping/PingRegistrado.v1.schema.json"
    ))
    .unwrap();
    jsonschema::options()
        .with_base_uri("https://contratos.test/ping/PingRegistrado.v1.schema.json")
        .with_retriever(Copia)
        .should_validate_formats(true)
        .build(&esquema)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn contrato_del_evento_emitido() {
    let (bd, n) = (bd().await, nats().await);
    let c = n.conectar().await;
    n.crear_streams(&c, &["ping"]).await;
    let _r = relay(bd.pool_relay().await, &c, OpcionesRelay::default());
    let eventos = publicar(&bd.pool_app().await, TENANT_A, vec![ping("ping", "hola")]).await;

    let m = &mensajes(&c, "PING", "sv.ping.ping_registrado.v1", 1).await[0];
    let sobre: Value = serde_json::from_slice(&m.payload).unwrap();
    let esquema = esquema_de_ping();
    let errores: Vec<String> = esquema.iter_errors(&sobre).map(|e| e.to_string()).collect();
    assert!(errores.is_empty(), "{errores:?}\n{sobre}");
    // El validador sí mira el sobre común: sin tenantid falla.
    let mut malo = sobre.clone();
    malo.as_object_mut().unwrap().remove("tenantid");
    assert!(!esquema.is_valid(&malo));

    let h = m.headers.as_ref().unwrap();
    let id = eventos[0].id.to_string();
    assert_eq!(h.get("Nats-Msg-Id").unwrap().as_str(), id);
    assert_eq!(
        h.get("Content-Type").unwrap().as_str(),
        "application/cloudevents+json"
    );
    assert_eq!(h.get("traceparent").unwrap().as_str(), eventos[0].traza);
    assert_eq!(Evento::de_json(&m.payload).unwrap().id, eventos[0].id);
}

#[tokio::test(flavor = "multi_thread")]
async fn encolar_es_atomico_con_el_cambio() {
    let bd = bd().await;
    let (app, rel) = (bd.pool_app().await, bd.pool_relay().await);
    let mut tx = TxTenant::iniciar(&app, tenant(TENANT_A)).await.unwrap();
    encolar(&mut tx, ping("ping", "x")).await.unwrap();
    drop(tx);
    assert_eq!(pendientes(&rel).await, 0, "rollback");

    let mut tx = TxTenant::iniciar(&app, tenant(TENANT_A)).await.unwrap();
    let mut malo = ping("ping", "x");
    malo.version_agregado = 0;
    let r = encolar_lote(&mut tx, vec![ping("ping", "x"), malo]).await;
    assert!(matches!(r, Err(ErrorEncolar::Sobre(_))));
    assert!(encolar_lote(&mut tx, vec![]).await.unwrap().is_empty());
    tx.confirmar().await.unwrap();
    assert_eq!(pendientes(&rel).await, 0, "todos o ninguno");
}

#[tokio::test(flavor = "multi_thread")]
async fn dos_relays_sin_duplicar_ni_perder() {
    let (bd, n) = (bd().await, nats().await);
    let c = n.conectar().await;
    n.crear_streams(&c, &["paralelo"]).await;
    let app = bd.pool_app().await;
    let mut ids = HashSet::new();
    for _ in 0..10 {
        let lote = (0..50)
            .map(|i| ping("paralelo", &format!("m{i}")))
            .collect();
        ids.extend(
            publicar(&app, TENANT_A, lote)
                .await
                .iter()
                .map(|e| e.id.to_string()),
        );
    }
    let op = OpcionesRelay {
        lote: 20,
        ..Default::default()
    };
    let _r1 = relay(bd.pool_relay().await, &c, op.clone());
    let _r2 = relay(bd.pool_relay().await, &n.conectar().await, op);
    let rel = bd.pool_relay().await;
    hasta("outbox vacío", || async { pendientes(&rel).await == 0 }).await;
    let recibidos: HashSet<String> = mensajes(&c, "PARALELO", "", 500)
        .await
        .iter()
        .map(|m| {
            m.headers
                .as_ref()
                .unwrap()
                .get("Nats-Msg-Id")
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(recibidos, ids);
    let info =
        c.js.get_stream("PARALELO")
            .await
            .unwrap()
            .get_info()
            .await
            .unwrap();
    assert_eq!(info.state.messages, 500);
}

#[tokio::test(flavor = "multi_thread")]
async fn un_subject_sin_stream_no_frena_a_los_demas() {
    let (bd, n) = (bd().await, nats().await);
    let c = n.conectar().await;
    n.crear_streams(&c, &["constream"]).await;
    let app = bd.pool_app().await;
    publicar(
        &app,
        TENANT_A,
        (0..5).map(|_| ping("huerfano", "x")).collect(),
    )
    .await;
    publicar(&app, TENANT_A, vec![ping("constream", "x")]).await;
    let op = OpcionesRelay {
        lote: 2,
        reintento_sin_stream: Duration::from_secs(1),
        ..Default::default()
    };
    let _r = relay(bd.pool_relay().await, &c, op);
    mensajes(&c, "CONSTREAM", "", 1).await;
    let rel = bd.pool_relay().await;
    hasta("quedan los huérfanos", || async {
        pendientes(&rel).await == 5
    })
    .await;
    // Al crear el stream, salen.
    n.crear_streams(&c, &["huerfano"]).await;
    hasta("outbox vacío", || async { pendientes(&rel).await == 0 }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn el_relay_limpia_lo_vencido() {
    let (bd, n) = (bd().await, nats().await);
    let app = bd.pool_app().await;
    publicar(
        &app,
        TENANT_A,
        (0..3).map(|_| ping("limpieza", "x")).collect(),
    )
    .await;
    let owner = sv_plataforma::datos::abrir(&bd.relay, 1).await.unwrap();
    // Uno vencido, uno reciente y uno pendiente.
    for (dias, orden) in [(8, 0_i64), (6, 1)] {
        sqlx::query(
            "UPDATE outbox SET publicado_en = now() - make_interval(days => $1)
             WHERE id = (SELECT id FROM outbox ORDER BY id OFFSET $2 LIMIT 1)",
        )
        .bind(dias)
        .bind(orden)
        .execute(&owner)
        .await
        .unwrap();
    }
    let mut tx = TxTenant::iniciar(&app, tenant(TENANT_A)).await.unwrap();
    for (clave, horas) in [("vieja", 25), ("nueva", 23)] {
        sqlx::query(
            "INSERT INTO idempotencia (tenant_id, clave, hash_req, respuesta, estado, creado_en)
             VALUES ($1, $2, '', '{}', 200, now() - make_interval(hours => $3))",
        )
        .bind(TENANT_A)
        .bind(clave)
        .bind(horas)
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    tx.confirmar().await.unwrap();
    let _r = relay(
        bd.pool_relay().await,
        &n.conectar().await,
        OpcionesRelay::default(),
    );
    hasta("limpieza", || async {
        let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
            .fetch_one(&owner)
            .await
            .unwrap();
        let claves: Vec<String> = sqlx::query_scalar("SELECT clave FROM idempotencia")
            .fetch_all(&owner)
            .await
            .unwrap();
        outbox == 2 && claves == ["nueva"]
    })
    .await;
}

/// Inserta un producto por evento y encola otro; falla las primeras `fallas` veces.
struct Efecto {
    llamadas: Arc<AtomicU32>,
    fallas: u32,
    falla: fn() -> ErrorManejador,
    encolar: Option<&'static str>,
}

impl Manejador for Efecto {
    async fn manejar(&self, tx: &mut TxTenant, e: &Evento) -> Result<(), ErrorManejador> {
        sqlx::query("INSERT INTO productos (tenant_id, id, nombre) VALUES ($1, $2, 'x')")
            .bind(tx.tenant().uuid())
            .bind(e.agregado)
            .execute(&mut **tx)
            .await?;
        if let Some(ctx) = self.encolar {
            encolar(tx, ping(ctx, "derivado")).await?;
        }
        if self.llamadas.fetch_add(1, Ordering::SeqCst) < self.fallas {
            return Err((self.falla)());
        }
        Ok(())
    }
}

fn reintentable() -> ErrorManejador {
    ErrorManejador::Reintentable("todavía\nno".into())
}

fn efecto(fallas: u32, falla: fn() -> ErrorManejador) -> (Efecto, Arc<AtomicU32>) {
    let llamadas = Arc::new(AtomicU32::new(0));
    let e = Efecto {
        llamadas: Arc::clone(&llamadas),
        fallas,
        falla,
        encolar: None,
    };
    (e, llamadas)
}

fn consumidor(
    pool: PgPool,
    c: &ConexionNats,
    stream: &str,
    durable: &str,
    m: impl Manejador + 'static,
) -> DropGuard {
    let parar = CancellationToken::new();
    let cfg = Consumidor {
        max_entregas: 3,
        esperas: vec![Duration::from_millis(50)],
        espera_ack: Duration::from_secs(5),
        ..Consumidor::nuevo(stream, durable)
    };
    tokio::spawn(consumir(pool, c.clone(), cfg, m, parar.clone()));
    parar.drop_guard()
}

async fn enviar(c: &ConexionNats, subject: &str, cuerpo: impl Into<Vec<u8>>) {
    let cuerpo: Vec<u8> = cuerpo.into();
    c.js.publish(subject.to_owned(), cuerpo.into())
        .await
        .unwrap()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn consumidor_idempotente_por_tenant_con_causa() {
    let (bd, n) = (bd().await, nats().await);
    let (cr, cc) = (n.conectar().await, n.conectar().await);
    n.crear_streams(&cr, &["origen", "derivado"]).await;
    let app = bd.pool_app().await;
    let _r = relay(bd.pool_relay().await, &cr, OpcionesRelay::default());
    let e = publicar(&app, TENANT_A, vec![ping("origen", "a")])
        .await
        .remove(0);
    publicar(&app, TENANT_B, vec![ping("origen", "b")]).await;
    let (mut m, llamadas) = efecto(0, reintentable);
    m.encolar = Some("derivado");
    let _c = consumidor(app.clone(), &cc, "ORIGEN", "idempotente", m);

    let derivados = mensajes(&cr, "DERIVADO", "", 2).await;
    let d = derivados
        .iter()
        .map(|m| Evento::de_json(&m.payload).unwrap())
        .find(|d| d.causa == Some(e.id))
        .unwrap();
    assert_eq!(d.correlacion, e.correlacion);
    assert_eq!(d.tenant, e.tenant);

    // El mismo evento otra vez, sin Nats-Msg-Id: lo descarta la inbox.
    enviar(&cr, "sv.origen.ping_registrado.v1", e.a_json().unwrap()).await;
    let info = || async {
        let mut c: async_nats::jetstream::consumer::PullConsumer = cr
            .js
            .get_consumer_from_stream("idempotente", "ORIGEN")
            .await
            .unwrap();
        c.info().await.unwrap().ack_floor.stream_sequence
    };
    hasta("tres confirmados", || async { info().await == 3 }).await;
    assert_eq!(llamadas.load(Ordering::SeqCst), 2);
    for t in [TENANT_A, TENANT_B] {
        assert_eq!(contar_productos(&app, tenant(t)).await, 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reintenta_y_luego_aplica_una_vez() {
    let (bd, n) = (bd().await, nats().await);
    let c = n.conectar().await;
    n.crear_streams(&c, &["reintento"]).await;
    let app = bd.pool_app().await;
    let _r = relay(bd.pool_relay().await, &c, OpcionesRelay::default());
    publicar(&app, TENANT_A, vec![ping("reintento", "x")]).await;
    let (m, llamadas) = efecto(2, reintentable);
    let _c = consumidor(app.clone(), &c, "REINTENTO", "reintento", m);
    let t = tenant(TENANT_A);
    hasta("aplicado", || async {
        contar_productos(&app, t).await == 1
    })
    .await;
    assert_eq!(llamadas.load(Ordering::SeqCst), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_la_dlq_por_agotar_intentos_error_permanente_panico_o_sobre_invalido() {
    let (bd, n) = (bd().await, nats().await);
    let c = n.conectar().await;
    n.crear_streams(&c, &["agotado", "permanente", "panico", "invalido"])
        .await;
    let app = bd.pool_app().await;
    let _r = relay(bd.pool_relay().await, &c, OpcionesRelay::default());
    let casos: [(&str, fn() -> ErrorManejador, u32, &str); 4] = [
        ("agotado", reintentable, 3, "todavía no"),
        (
            "permanente",
            || ErrorManejador::Permanente("sin arreglo".into()),
            1,
            "sin arreglo",
        ),
        ("panico", || panic!("ay"), 3, "pánico en el manejador: ay"),
        ("invalido", reintentable, 0, "sobre inválido"),
    ];
    for (ctx, falla, intentos, motivo) in casos {
        let (m, llamadas) = efecto(u32::MAX, falla);
        let _c = consumidor(app.clone(), &c, &ctx.to_uppercase(), ctx, m);
        let subject = format!("sv.{ctx}.ping_registrado.v1");
        if ctx == "invalido" {
            enviar(&c, &subject, r#"{"specversion":"1.0"}"#).await;
        } else {
            publicar(&app, TENANT_A, vec![ping(ctx, "x")]).await;
        }
        let m = &mensajes(&c, "DLQ", &subject_dlq(ctx), 1).await[0];
        let h = m.headers.as_ref().unwrap();
        let v = |k: &str| h.get(k).unwrap().to_string();
        assert!(
            v(CABECERA_DLQ_MOTIVO).contains(motivo),
            "{ctx}: {}",
            v(CABECERA_DLQ_MOTIVO)
        );
        assert_eq!(v(CABECERA_DLQ_SUBJECT), subject);
        assert_eq!(
            v(CABECERA_DLQ_ENTREGAS),
            intentos.max(1).to_string(),
            "{ctx}"
        );
        assert_eq!(llamadas.load(Ordering::SeqCst), intentos, "{ctx}");
    }
    assert_eq!(
        contar_productos(&app, tenant(TENANT_A)).await,
        0,
        "todo se deshizo"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn configuracion_de_consumidor_invalida() {
    let bd = bd().await;
    let c = nats().await.conectar().await;
    let (m, _) = efecto(0, reintentable);
    let r = consumir(
        bd.pool_app().await,
        c,
        Consumidor::nuevo("X", "con.punto"),
        m,
        CancellationToken::new(),
    )
    .await;
    assert!(r.is_err());
}
