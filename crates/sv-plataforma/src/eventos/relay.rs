//! Relay del outbox a JetStream.

use std::{collections::HashMap, time::Duration};

use async_nats::{
    HeaderMap,
    jetstream::context::{GetStreamByNameErrorKind, PublishErrorKind},
};
use opentelemetry::KeyValue;
use sqlx::{PgPool, postgres::PgListener};
use time::OffsetDateTime;
use tokio::{
    sync::Notify,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use uuid::Uuid;

use super::{CANAL_OUTBOX, ConexionNats, TIPO_MENSAJE, metricas::METRICAS, traza};
use crate::ErrorCaja;

/// Las claves de idempotencia vencen a las 24 h (R84).
const TTL_IDEMPOTENCIA: Duration = Duration::from_secs(24 * 3600);
const LOTE_LIMPIEZA: i64 = 1000;
/// Una conexión que duró más que esto antes de caer reinicia la cuenta de fallos.
pub(super) const TRAMO_SANO: Duration = Duration::from_secs(60);

/// Opciones de [`correr_relay`].
#[derive(Clone, Debug)]
pub struct OpcionesRelay {
    /// Filas por lote.
    pub lote: usize,
    /// Red de seguridad si se pierde un NOTIFY.
    pub sondeo: Duration,
    /// Límite de cada lote: leer, publicar y marcar.
    pub limite_lote: Duration,
    /// Espera máxima entre reintentos si NATS o la base fallan.
    pub espera_max: Duration,
    /// Tiempo que se aparta un subject que ningún stream captura.
    pub reintento_sin_stream: Duration,
    /// Antigüedad del outbox publicado que se borra (R78).
    pub retencion: Duration,
    /// Cada cuánto se limpia.
    pub intervalo_limpieza: Duration,
}

impl Default for OpcionesRelay {
    fn default() -> Self {
        Self {
            lote: 100,
            sondeo: Duration::from_secs(1),
            limite_lote: Duration::from_secs(10),
            espera_max: Duration::from_secs(5),
            reintento_sin_stream: Duration::from_secs(30),
            retencion: Duration::from_secs(7 * 24 * 3600),
            intervalo_limpieza: Duration::from_secs(3600),
        }
    }
}

/// 100 ms, 200 ms, 400 ms… hasta `max`.
pub(super) fn espera_creciente(fallos: u32, max: Duration) -> Duration {
    let factor = 1_u32
        .checked_shl(fallos.saturating_sub(1))
        .unwrap_or(u32::MAX);
    Duration::from_millis(100).saturating_mul(factor).min(max)
}

/// Se registra el primer fallo y luego uno de cada 12.
pub(super) fn conviene_registrar(fallos: u32) -> bool {
    fallos == 1 || fallos.is_multiple_of(12)
}

/// Publica en JetStream los eventos pendientes del outbox hasta que se cancele.
/// `pool` es del rol `<svc>_relay`, con al menos 3 conexiones (una queda para LISTEN).
///
/// Lo despierta el NOTIFY del outbox y, como red de seguridad, un sondeo. Cada
/// lote toma filas con `FOR UPDATE SKIP LOCKED` (varios relays no publican la
/// misma fila), publica en orden con `Nats-Msg-Id` = id y espera el PubAck antes
/// de marcar `publicado_en`. Si NATS no está, los eventos quedan en el outbox.
/// Un subject que ningún stream captura se aparta sin frenar a los demás. También
/// limpia el outbox publicado y las claves de idempotencia vencidas.
pub async fn correr_relay(
    pool: PgPool,
    nats: ConexionNats,
    opciones: OpcionesRelay,
    cancelar: CancellationToken,
) {
    let despertar = Notify::new();
    let mut relay = Relay {
        pool: pool.clone(),
        nats,
        op: opciones.clone(),
        sin_stream: HashMap::new(),
    };
    let tareas = async {
        tokio::join!(
            relay.publicar_siempre(&despertar),
            escuchar(&pool, &despertar, opciones.espera_max),
            limpiar_siempre(&pool, &opciones),
        )
    };
    // Al cancelar se sueltan las transacciones en curso (ROLLBACK).
    tokio::select! {
        () = cancelar.cancelled() => {}
        _ = tareas => {}
    }
}

struct Relay {
    pool: PgPool,
    nats: ConexionNats,
    op: OpcionesRelay,
    /// Subjects que ningún stream captura → hora del próximo intento.
    sin_stream: HashMap<String, Instant>,
}

#[derive(sqlx::FromRow)]
struct Fila {
    id: Uuid,
    subject: String,
    payload: String,
    trace_context: Option<String>,
    /// Desde el INSERT hasta la lectura, con el reloj de la base.
    espera_us: i64,
}

impl Relay {
    async fn publicar_siempre(&mut self, despertar: &Notify) {
        let mut fallos = 0_u32;
        loop {
            match self.drenar().await {
                Ok(()) => {
                    if fallos > 0 {
                        tracing::info!(fallos, "outbox publicado tras fallos");
                        fallos = 0;
                    }
                    tokio::select! {
                        () = despertar.notified() => {}
                        () = sleep(self.op.sondeo) => {}
                    }
                }
                Err(error) => {
                    fallos = fallos.saturating_add(1);
                    METRICAS
                        .errores_relay
                        .add(1, &[KeyValue::new("motivo", "lote")]);
                    if conviene_registrar(fallos) {
                        tracing::warn!(fallos, %error, "no se pudo publicar el outbox; se reintenta");
                    }
                    sleep(espera_creciente(fallos, self.op.espera_max)).await;
                }
            }
        }
    }

    /// Publica lotes hasta vaciar el outbox o fallar.
    async fn drenar(&mut self) -> Result<(), ErrorCaja> {
        loop {
            let leidas = timeout(self.op.limite_lote, self.lote())
                .await
                .map_err(|_| "relay: lote fuera de tiempo")??;
            if leidas < self.op.lote {
                return Ok(());
            }
        }
    }

    /// Publica hasta un lote de filas y devuelve cuántas tomó. Las publicadas se
    /// marcan aunque una posterior falle.
    async fn lote(&mut self) -> Result<usize, ErrorCaja> {
        let ahora = Instant::now();
        self.sin_stream.retain(|_, hasta| ahora < *hasta);
        // Los apartados no se leen: sus filas (las más antiguas) llenarían cada lote.
        let apartados: Vec<String> = self.sin_stream.keys().cloned().collect();

        let mut tx = self.pool.begin().await?;
        let filas: Vec<Fila> = sqlx::query_as(
            "SELECT id, subject, payload::text AS payload, trace_context,
                    (EXTRACT(EPOCH FROM clock_timestamp() - creado_en) * 1000000)::bigint AS espera_us
             FROM outbox WHERE publicado_en IS NULL AND subject <> ALL($2)
             ORDER BY creado_en, id LIMIT $1 FOR UPDATE SKIP LOCKED",
        )
        .bind(i64::try_from(self.op.lote)?)
        .bind(apartados)
        .fetch_all(&mut *tx)
        .await?;
        let leido = Instant::now();
        let total = filas.len();

        let mut publicadas = Vec::with_capacity(total);
        let mut fallo = None;
        for f in filas {
            if self.sin_stream.contains_key(&f.subject) {
                continue; // conserva el orden dentro del subject
            }
            let id = f.id;
            let subject = f.subject.clone();
            match self.publicar(f, leido).await {
                Ok(()) => publicadas.push(id),
                Err(FalloPublicar::SinStream) => {
                    METRICAS
                        .errores_relay
                        .add(1, &[KeyValue::new("motivo", "sin_stream")]);
                    tracing::warn!(
                        subject,
                        "ningún stream captura el subject; sus eventos esperan en el outbox"
                    );
                    self.sin_stream
                        .insert(subject, Instant::now() + self.op.reintento_sin_stream);
                }
                Err(FalloPublicar::Otro(e)) => {
                    fallo = Some(e); // NATS caído o lento: el resto espera
                    break;
                }
            }
        }
        if !publicadas.is_empty() {
            sqlx::query("UPDATE outbox SET publicado_en = clock_timestamp() WHERE id = ANY($1)")
                .bind(publicadas)
                .execute(&mut *tx)
                .await?;
            // Si falla, JetStream ya los tiene: se publican otra vez y
            // Nats-Msg-Id o la inbox descartan el duplicado.
            tx.commit().await?;
        }
        fallo.map_or(Ok(total), Err)
    }

    /// Envía una fila y espera el PubAck, continuando la traza del cambio.
    async fn publicar(&self, f: Fila, leido: Instant) -> Result<(), FalloPublicar> {
        let span = tracing::info_span!(
            "outbox.publicar",
            otel.name = format!("{} publish", f.subject),
            otel.kind = "producer",
            messaging.system = "nats",
            messaging.destination.name = f.subject,
            messaging.message.id = %f.id,
            messaging.operation.type = "send",
        );
        if let Some(t) = &f.trace_context {
            traza::continuar(&span, t);
        }
        async {
            // El cliente guardaría el mensaje hasta reconectar: mejor fallar ya y
            // que lo conserve el outbox.
            if !self.nats.conectada() {
                return Err(FalloPublicar::Otro("sin conexión a NATS".into()));
            }
            let mut h = HeaderMap::new();
            h.insert("Content-Type", TIPO_MENSAJE);
            h.insert(async_nats::header::NATS_MESSAGE_ID, f.id.to_string());
            if let Some(t) = traza::actual().or(f.trace_context) {
                h.insert(traza::CABECERA, t);
            }
            let js = &self.nats.js;
            let r = async {
                js.publish_with_headers(f.subject.clone(), h, f.payload.into())
                    .await?
                    .await
            }
            .await;
            match r {
                Ok(ack) => {
                    METRICAS
                        .publicados
                        .add(1, &[KeyValue::new("duplicado", ack.duplicate)]);
                    let espera = Duration::from_micros(u64::try_from(f.espera_us).unwrap_or(0));
                    METRICAS
                        .latencia
                        .record((espera + leido.elapsed()).as_secs_f64(), &[]);
                    Ok(())
                }
                // Sin respuesta de JetStream puede faltar el stream o que aún no
                // esté listo: se distingue preguntando por el stream del subject.
                Err(e)
                    if e.kind() == PublishErrorKind::StreamNotFound
                        && js
                            .stream_by_subject(f.subject.clone())
                            .await
                            .is_err_and(|e| e.kind() == GetStreamByNameErrorKind::NotFound) =>
                {
                    Err(FalloPublicar::SinStream)
                }
                Err(e) => Err(FalloPublicar::Otro(e.into())),
            }
        }
        .instrument(span)
        .await
    }
}

enum FalloPublicar {
    SinStream,
    Otro(ErrorCaja),
}

/// Mantiene un LISTEN en una conexión propia y avisa con cada NOTIFY.
async fn escuchar(pool: &PgPool, despertar: &Notify, espera_max: Duration) {
    let mut fallos = 0_u32;
    loop {
        let inicio = Instant::now();
        let Err(error) = escuchar_una_vez(pool, despertar).await else {
            continue;
        };
        if inicio.elapsed() > TRAMO_SANO {
            fallos = 0;
        }
        fallos = fallos.saturating_add(1);
        if conviene_registrar(fallos) {
            tracing::warn!(fallos, %error, "LISTEN del outbox interrumpido; el sondeo sigue activo");
        }
        sleep(espera_creciente(fallos, espera_max)).await;
    }
}

async fn escuchar_una_vez(pool: &PgPool, despertar: &Notify) -> Result<(), sqlx::Error> {
    let mut l = PgListener::connect_with(pool).await?;
    l.listen(CANAL_OUTBOX).await?;
    loop {
        // Al empezar, con cada aviso y tras una reconexión (None): pudo perderse alguno.
        despertar.notify_one();
        l.try_recv().await?;
    }
}

async fn limpiar_siempre(pool: &PgPool, op: &OpcionesRelay) {
    loop {
        match timeout(Duration::from_secs(60), limpiar(pool, op.retencion)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "limpieza del outbox falló"),
            Err(_) => tracing::warn!("limpieza del outbox fuera de tiempo"),
        }
        sleep(op.intervalo_limpieza).await;
    }
}

/// Borra en lotes el outbox publicado y las claves de idempotencia vencidas.
async fn limpiar(pool: &PgPool, retencion: Duration) -> Result<(), sqlx::Error> {
    let ahora = OffsetDateTime::now_utc();
    for (sql, corte) in [
        (
            "DELETE FROM outbox WHERE id IN (
                SELECT id FROM outbox WHERE publicado_en < $1 LIMIT $2)",
            ahora - retencion,
        ),
        (
            "DELETE FROM idempotencia WHERE (tenant_id, clave) IN (
                SELECT tenant_id, clave FROM idempotencia WHERE creado_en < $1 LIMIT $2)",
            ahora - TTL_IDEMPOTENCIA,
        ),
    ] {
        loop {
            let r = sqlx::query(sql)
                .bind(corte)
                .bind(LOTE_LIMPIEZA)
                .execute(pool)
                .await?;
            if r.rows_affected() < LOTE_LIMPIEZA.unsigned_abs() {
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod pruebas {
    use super::*;

    #[test]
    fn la_espera_crece_hasta_el_maximo() {
        let max = Duration::from_secs(5);
        let ms = |n| espera_creciente(n, max).as_millis();
        assert_eq!(
            [ms(1), ms(2), ms(3), ms(7), ms(500)],
            [100, 200, 400, 5000, 5000]
        );
    }
}
