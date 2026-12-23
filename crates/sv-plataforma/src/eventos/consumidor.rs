//! Consumidor durable idempotente con DLQ.

use std::{future::Future, panic::AssertUnwindSafe, time::Duration};

use async_nats::{
    HeaderMap,
    header::HeaderValue,
    jetstream::{
        AckKind, Message,
        consumer::{AckPolicy, DeliverPolicy, pull},
    },
};
use futures_util::{FutureExt as _, StreamExt as _};
use opentelemetry::KeyValue;
use sqlx::PgPool;
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use super::{
    ConexionNats, ErrorEncolar, Evento, SobreInvalido,
    metricas::METRICAS,
    relay::{TRAMO_SANO, conviene_registrar, espera_creciente},
    traza,
};
use crate::{
    ErrorCaja,
    datos::{Causa, TxTenant},
};

/// Cabecera de la DLQ: consumidor que lo descartó.
pub const CABECERA_DLQ_CONSUMIDOR: &str = "Sv-Dlq-Consumidor";
/// Cabecera de la DLQ: motivo.
pub const CABECERA_DLQ_MOTIVO: &str = "Sv-Dlq-Motivo";
/// Cabecera de la DLQ: subject original.
pub const CABECERA_DLQ_SUBJECT: &str = "Sv-Dlq-Subject";
/// Cabecera de la DLQ: stream original.
pub const CABECERA_DLQ_STREAM: &str = "Sv-Dlq-Stream";
/// Cabecera de la DLQ: secuencia en el stream original.
pub const CABECERA_DLQ_SECUENCIA: &str = "Sv-Dlq-Secuencia";
/// Cabecera de la DLQ: entregas hechas.
pub const CABECERA_DLQ_ENTREGAS: &str = "Sv-Dlq-Entregas";

/// Entregas que JetStream permite tras `max_entregas`, por si falla la
/// publicación en la DLQ o hubo reentregas por `espera_ack`.
const ENTREGAS_EXTRA_DLQ: u32 = 3;
const LIMITE_DLQ: Duration = Duration::from_secs(5);

/// Fallo de un [`Manejador`].
#[derive(Debug, thiserror::Error)]
pub enum ErrorManejador {
    /// Sin arreglo: el evento va a la DLQ sin reintentos.
    #[error("{0}")]
    Permanente(ErrorCaja),
    /// Se reintenta con espera hasta `max_entregas`.
    #[error("{0}")]
    Reintentable(ErrorCaja),
}

impl From<sqlx::Error> for ErrorManejador {
    fn from(e: sqlx::Error) -> Self {
        Self::Reintentable(e.into())
    }
}

impl From<SobreInvalido> for ErrorManejador {
    fn from(e: SobreInvalido) -> Self {
        Self::Permanente(e.into())
    }
}

impl From<ErrorEncolar> for ErrorManejador {
    fn from(e: ErrorEncolar) -> Self {
        match e {
            ErrorEncolar::Sobre(e) => e.into(),
            ErrorEncolar::Datos(e) => e.into(),
        }
    }
}

/// Efecto de un evento, en la misma transacción que lo registra en la inbox: si
/// falla (o entra en pánico) se deshace todo.
///
/// Para descartar versiones antiguas del agregado, comparar
/// [`Evento::version_agregado`] con la guardada (R82).
pub trait Manejador: Send + Sync {
    /// Aplica `evento` en `tx` (del tenant del evento). Los eventos que se
    /// encolen en ella lo llevan como causa.
    fn manejar(
        &self,
        tx: &mut TxTenant,
        evento: &Evento,
    ) -> impl Future<Output = Result<(), ErrorManejador>> + Send;
}

/// Configuración de un consumidor (R80).
#[derive(Clone, Debug)]
pub struct Consumidor {
    /// Stream, p. ej. `CATALOGO`.
    pub stream: String,
    /// Nombre: durable de JetStream, `inbox.consumidor` y `sv.dlq.<durable>`.
    pub durable: String,
    /// Filtro; vacío = todo el stream.
    pub subjects: Vec<String>,
    /// Intentos antes de la DLQ.
    pub max_entregas: u32,
    /// Espera antes de cada reintento, según el intento (el último se repite).
    pub esperas: Vec<Duration>,
    /// Sin respuesta en este plazo, JetStream reentrega el mensaje.
    pub espera_ack: Duration,
    /// Mensajes pedidos por adelantado: su `espera_ack` corre mientras esperan.
    pub lote: usize,
}

impl Consumidor {
    /// Consumidor con los valores por defecto de la plataforma.
    #[must_use]
    pub fn nuevo(stream: &str, durable: &str) -> Self {
        Self {
            stream: stream.to_owned(),
            durable: durable.to_owned(),
            subjects: Vec::new(),
            max_entregas: 5,
            esperas: [1, 5, 30, 120].map(Duration::from_secs).to_vec(),
            espera_ack: Duration::from_secs(30),
            lote: 10,
        }
    }

    fn validar(&self) -> Result<(), ErrorConsumidor> {
        let nombre = !self.durable.is_empty()
            && self.durable.len() <= 64
            && self
                .durable
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        let ok = nombre
            && !self.stream.is_empty()
            && self.max_entregas > 0
            && !self.esperas.is_empty()
            && !self.espera_ack.is_zero()
            && self.lote > 0;
        if ok {
            Ok(())
        } else {
            Err(ErrorConsumidor(self.durable.clone()))
        }
    }

    fn espera(&self, entrega: u32) -> Duration {
        let i = usize::try_from(entrega.saturating_sub(1)).unwrap_or(usize::MAX);
        self.esperas
            .get(i)
            .or(self.esperas.last())
            .copied()
            .unwrap_or_default()
    }
}

/// Configuración de [`Consumidor`] inválida.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("eventos: consumidor {0:?} mal configurado")]
pub struct ErrorConsumidor(String);

/// Subject de la DLQ de un consumidor (ADR-015 §4).
#[must_use]
pub fn subject_dlq(durable: &str) -> String {
    format!("sv.dlq.{durable}")
}

/// Crea o actualiza el durable y procesa sus mensajes uno a uno hasta que se
/// cancele. Si NATS no está, reintenta. `pool` es del rol `<svc>_app`.
///
/// Por mensaje: valida el sobre, abre la transacción del tenant del evento e
/// inserta (consumidor, id) en la inbox; si ya estaba, solo confirma. Si el
/// manejador falla se reintenta con espera; en el intento `max_entregas`, o si
/// el error es permanente o el sobre es inválido, va a `sv.dlq.<durable>` (R81).
///
/// # Errors
/// Solo si la configuración es inválida.
pub async fn consumir(
    pool: PgPool,
    nats: ConexionNats,
    cfg: Consumidor,
    manejador: impl Manejador,
    cancelar: CancellationToken,
) -> Result<(), ErrorConsumidor> {
    cfg.validar()?;
    // Las series de la DLQ nacen en 0: si nacieran con el primer evento,
    // increase() en la alerta daría 0 (R101).
    for publicado in [true, false] {
        METRICAS.dlq.add(0, &atributos_dlq(&cfg.durable, publicado));
    }
    let c = Ciclo {
        pool,
        nats,
        cfg,
        manejador,
        cancelar,
    };
    let mut fallos = 0_u32;
    loop {
        let inicio = Instant::now();
        let error = tokio::select! {
            () = c.cancelar.cancelled() => return Ok(()),
            r = c.abrir() => match r {
                Ok(mensajes) => match c.leer(mensajes).await {
                    Some(e) => e,
                    None => return Ok(()),
                },
                Err(e) => e,
            },
        };
        if inicio.elapsed() > TRAMO_SANO {
            fallos = 0;
        }
        fallos = fallos.saturating_add(1);
        if conviene_registrar(fallos) {
            tracing::warn!(consumidor = c.cfg.durable, fallos, %error, "consumidor interrumpido; se reintenta");
        }
        tokio::select! {
            () = c.cancelar.cancelled() => return Ok(()),
            () = sleep(espera_creciente(fallos, Duration::from_secs(5))) => {}
        }
    }
}

fn atributos_dlq(durable: &str, publicado: bool) -> [KeyValue; 2] {
    [
        KeyValue::new("consumidor", durable.to_owned()),
        KeyValue::new("publicado", publicado),
    ]
}

struct Ciclo<M> {
    pool: PgPool,
    nats: ConexionNats,
    cfg: Consumidor,
    manejador: M,
    cancelar: CancellationToken,
}

enum Aplicado {
    Ok,
    Duplicado,
}

/// Origen de un mensaje.
struct Entrega {
    numero: u32,
    stream: String,
    secuencia: u64,
}

impl<M: Manejador> Ciclo<M> {
    async fn abrir(&self) -> Result<pull::Stream, ErrorCaja> {
        let consumidor = self
            .nats
            .js
            .create_consumer_on_stream(
                pull::Config {
                    durable_name: Some(self.cfg.durable.clone()),
                    filter_subjects: self.cfg.subjects.clone(),
                    // Un durable nuevo empieza por lo más antiguo del stream (R89).
                    deliver_policy: DeliverPolicy::All,
                    ack_policy: AckPolicy::Explicit,
                    ack_wait: self.cfg.espera_ack,
                    max_deliver: i64::from(
                        self.cfg.max_entregas.saturating_add(ENTREGAS_EXTRA_DLQ),
                    ),
                    ..Default::default()
                },
                &self.cfg.stream,
            )
            .await?;
        Ok(consumidor
            .stream()
            .max_messages_per_batch(self.cfg.lote)
            .messages()
            .await?)
    }

    /// Procesa mensajes hasta un error (lo devuelve) o hasta que se cancele (`None`).
    async fn leer(&self, mut mensajes: pull::Stream) -> Option<ErrorCaja> {
        loop {
            let m = tokio::select! {
                () = self.cancelar.cancelled() => return None,
                m = mensajes.next() => m,
            };
            match m {
                Some(Ok(m)) => self.recibir(m).await,
                Some(Err(e)) => return Some(e.into()),
                None => return Some("el servidor cerró la entrega".into()),
            }
            if self.cancelar.is_cancelled() {
                return None;
            }
        }
    }

    async fn recibir(&self, m: Message) {
        let entrega = match m.info() {
            Ok(i) => Entrega {
                numero: u32::try_from(i.delivered).unwrap_or(1).max(1),
                stream: i.stream.to_owned(),
                secuencia: i.stream_sequence,
            },
            Err(_) => Entrega {
                numero: 1,
                stream: String::new(),
                secuencia: 0,
            },
        };
        let sobre = Evento::de_json(&m.payload);
        let cabecera = m
            .headers
            .as_ref()
            .and_then(|h| h.get(traza::CABECERA))
            .map(|v| v.as_str().to_owned());
        let span = tracing::info_span!(
            "evento.procesar",
            otel.name = format!("{} process", m.subject),
            otel.kind = "consumer",
            otel.status_code = tracing::field::Empty,
            tenant_id = tracing::field::Empty,
            messaging.system = "nats",
            messaging.destination.name = %m.subject,
            messaging.consumer.group.name = self.cfg.durable,
            messaging.message.id = tracing::field::Empty,
            messaging.operation.type = "process",
            messaging.nats.delivery_count = entrega.numero,
        );
        if let Some(t) = cabecera.or_else(|| sobre.as_ref().ok().map(|e| e.traza.clone())) {
            traza::continuar(&span, &t);
        }
        if let Ok(e) = &sobre {
            span.record("tenant_id", e.tenant.to_string());
            span.record("messaging.message.id", e.id.to_string());
        }
        self.procesar(&m, &entrega, sobre).instrument(span).await;
    }

    /// Aplica un mensaje y lo confirma, lo reintenta o lo manda a la DLQ.
    async fn procesar(&self, m: &Message, entrega: &Entrega, sobre: Result<Evento, SobreInvalido>) {
        let e = match sobre {
            Ok(e) => e,
            Err(error) => return self.a_dlq(m, entrega, &error.to_string()).await,
        };
        let resultado = tokio::select! {
            r = self.aplicar(&e) => r,
            () = self.cancelar.cancelled() => {
                // Apagado: que otra instancia lo tome ya.
                self.responder(m, AckKind::Nak(None)).await;
                return;
            }
        };
        match resultado {
            Ok(a) => {
                // Si el ack se pierde, se reentrega y la inbox lo descarta.
                self.responder(m, AckKind::Ack).await;
                self.contar(match a {
                    Aplicado::Ok => "ok",
                    Aplicado::Duplicado => "duplicado",
                });
            }
            Err(ErrorManejador::Reintentable(error)) if entrega.numero < self.cfg.max_entregas => {
                tracing::Span::current().record("otel.status_code", "ERROR");
                let espera = self.cfg.espera(entrega.numero);
                tracing::warn!(
                    consumidor = self.cfg.durable, tipo = e.tipo, event_id = %e.id,
                    intento = entrega.numero, ?espera, %error,
                    "manejador falló; se reintenta"
                );
                self.responder(m, AckKind::Nak(Some(espera))).await;
                self.contar("reintento");
            }
            Err(error) => self.a_dlq(m, entrega, &error.to_string()).await,
        }
    }

    /// Inbox + manejador en una transacción del tenant del evento, con un límite
    /// algo menor que `espera_ack`. Un pánico se convierte en error.
    async fn aplicar(&self, e: &Evento) -> Result<Aplicado, ErrorManejador> {
        let limite = self.cfg.espera_ack - self.cfg.espera_ack / 10;
        let intento = AssertUnwindSafe(timeout(limite, self.en_transaccion(e))).catch_unwind();
        match intento.await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(ErrorManejador::Reintentable(
                "manejador fuera de tiempo".into(),
            )),
            Err(p) => {
                let texto = p
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| p.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                Err(ErrorManejador::Reintentable(
                    format!("pánico en el manejador: {texto}").into(),
                ))
            }
        }
    }

    async fn en_transaccion(&self, e: &Evento) -> Result<Aplicado, ErrorManejador> {
        let mut tx = TxTenant::iniciar(&self.pool, e.tenant).await?;
        tx.causa = Some(Causa {
            id: e.id,
            correlacion: e.correlacion,
        });
        let r = sqlx::query(
            "INSERT INTO inbox (tenant_id, consumidor, event_id) VALUES ($1, $2, $3)
             ON CONFLICT DO NOTHING",
        )
        .bind(e.tenant.uuid())
        .bind(&self.cfg.durable)
        .bind(e.id)
        .execute(&mut *tx)
        .await?;
        if r.rows_affected() == 0 {
            tx.revertir().await?;
            return Ok(Aplicado::Duplicado);
        }
        self.manejador.manejar(&mut tx, e).await?;
        tx.confirmar().await?;
        Ok(Aplicado::Ok)
    }

    /// Publica el mensaje original en la DLQ con el motivo y lo termina. Si la
    /// DLQ no responde, lo devuelve con espera; en la última entrega que permite
    /// JetStream lo cuenta en `sv.eventos.dlq{publicado=false}` (alerta) y el
    /// mensaje sigue en su stream.
    async fn a_dlq(&self, m: &Message, entrega: &Entrega, motivo: &str) {
        tracing::Span::current().record("otel.status_code", "ERROR");
        let durable = &self.cfg.durable;
        let mut h = HeaderMap::new();
        for (k, valores) in m.headers.iter().flat_map(HeaderMap::iter) {
            let nombre: &str = k.as_ref();
            if !nombre.starts_with("Nats-") {
                for v in valores {
                    h.append(k.clone(), v.clone());
                }
            }
        }
        h.insert(CABECERA_DLQ_CONSUMIDOR, durable.as_str());
        h.insert(
            CABECERA_DLQ_MOTIVO,
            HeaderValue::from_lossy(&una_linea(motivo, 1024)),
        );
        h.insert(CABECERA_DLQ_SUBJECT, m.subject.as_str());
        h.insert(CABECERA_DLQ_STREAM, entrega.stream.as_str());
        h.insert(CABECERA_DLQ_SECUENCIA, entrega.secuencia.to_string());
        h.insert(CABECERA_DLQ_ENTREGAS, entrega.numero.to_string());
        h.insert(
            async_nats::header::NATS_MESSAGE_ID,
            format!("dlq.{durable}.{}.{}", entrega.stream, entrega.secuencia),
        );
        let envio = async {
            self.nats
                .js
                .publish_with_headers(subject_dlq(durable), h, m.payload.clone())
                .await?
                .await?;
            Ok::<_, ErrorCaja>(())
        };
        let r = match timeout(LIMITE_DLQ, envio).await {
            Ok(r) => r,
            Err(e) => Err(e.into()),
        };
        let (subject, stream, secuencia, entregas) = (
            m.subject.as_str(),
            &entrega.stream,
            entrega.secuencia,
            entrega.numero,
        );
        match r {
            Ok(()) => {
                self.responder(m, AckKind::Term).await;
                METRICAS.dlq.add(1, &atributos_dlq(durable, true));
                self.contar("dlq");
                tracing::error!(
                    consumidor = durable,
                    subject,
                    stream,
                    secuencia,
                    entregas,
                    motivo,
                    "evento enviado a la DLQ"
                );
            }
            Err(error)
                if entrega.numero < self.cfg.max_entregas.saturating_add(ENTREGAS_EXTRA_DLQ) =>
            {
                tracing::error!(consumidor = durable, subject, %error, "no se pudo publicar en la DLQ; se reintenta");
                self.responder(m, AckKind::Nak(Some(self.cfg.espera(1))))
                    .await;
            }
            Err(error) => {
                self.responder(m, AckKind::Term).await;
                METRICAS.dlq.add(1, &atributos_dlq(durable, false));
                self.contar("dlq_fallida");
                tracing::error!(
                    consumidor = durable, subject, stream, secuencia, entregas, motivo, %error,
                    "no se pudo publicar en la DLQ en la última entrega; el evento queda solo en su stream"
                );
            }
        }
    }

    async fn responder(&self, m: &Message, tipo: AckKind) {
        if let Err(error) = m.ack_with(tipo).await {
            tracing::warn!(consumidor = self.cfg.durable, %error, "no se pudo responder al mensaje");
        }
    }

    fn contar(&self, resultado: &'static str) {
        METRICAS.procesados.add(
            1,
            &[
                KeyValue::new("consumidor", self.cfg.durable.clone()),
                KeyValue::new("resultado", resultado),
            ],
        );
    }
}

/// Una sola línea (las cabeceras NATS no admiten saltos) de `max` bytes o menos.
fn una_linea(s: &str, max: usize) -> String {
    let mut salida = String::with_capacity(s.len().min(max));
    for c in s.chars() {
        let c = if c == '\r' || c == '\n' { ' ' } else { c };
        if salida.len().saturating_add(c.len_utf8()) > max {
            break;
        }
        salida.push(c);
    }
    salida
}

#[cfg(test)]
mod pruebas {
    use super::*;

    #[test]
    fn motivo_en_una_linea_sin_cortar_caracteres() {
        assert_eq!(una_linea("a\r\nb", 10), "a  b");
        assert_eq!(una_linea("ññ", 3), "ñ");
    }

    #[test]
    fn configuracion_y_esperas() {
        let c = Consumidor::nuevo("CATALOGO", "precios_catalogo");
        assert!(c.validar().is_ok());
        assert_eq!(
            [1, 2, 4, 9].map(|n| c.espera(n).as_secs()),
            [1, 5, 120, 120]
        );
        for malo in ["", "a.b", "con espacio"] {
            assert!(Consumidor::nuevo("CATALOGO", malo).validar().is_err());
        }
        assert!(Consumidor::nuevo("", "x").validar().is_err());
        assert_eq!(subject_dlq("x"), "sv.dlq.x");
    }

    #[test]
    fn clasificacion_de_errores() {
        assert!(matches!(
            ErrorManejador::from(sqlx::Error::PoolTimedOut),
            ErrorManejador::Reintentable(_)
        ));
        assert!(matches!(
            ErrorManejador::from(ErrorEncolar::Sobre(SobreInvalido("x".into()))),
            ErrorManejador::Permanente(_)
        ));
    }
}
