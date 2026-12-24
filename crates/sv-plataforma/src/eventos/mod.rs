//! Contrato de eventos (ADR-015; `01-plataforma` design §4.2): sobre
//! CloudEvents 1.0, outbox transaccional ([`encolar`]), relay a NATS JetStream
//! ([`correr_relay`]) y consumidor idempotente con DLQ ([`consumir`]).
//!
//! Garantía: al menos una vez (outbox + JetStream) + inbox en la misma
//! transacción que el efecto = efecto exactamente una vez. No hay orden global:
//! el manejador descarta versiones antiguas con [`Evento::version_agregado`].

mod conexion;
mod consumidor;
mod metricas;
mod relay;
pub(crate) mod traza;

use rand::RngExt as _;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use time::{OffsetDateTime, UtcOffset, serde::rfc3339};
use uuid::Uuid;

pub use conexion::{ConexionNats, ConfigNats, chequeo, conectar};
pub use consumidor::{
    CABECERA_DLQ_CONSUMIDOR, CABECERA_DLQ_ENTREGAS, CABECERA_DLQ_MOTIVO, CABECERA_DLQ_SECUENCIA,
    CABECERA_DLQ_STREAM, CABECERA_DLQ_SUBJECT, Consumidor, ErrorConsumidor, ErrorManejador,
    Manejador, consumir, subject_dlq,
};
pub use relay::{OpcionesRelay, correr_relay};

use crate::{datos::TxTenant, tenant::TenantId};

const VERSION_CLOUDEVENTS: &str = "1.0";
const TIPO_DATA: &str = "application/json";
/// Tipo de contenido del mensaje NATS (CloudEvents en modo estructurado).
const TIPO_MENSAJE: &str = "application/cloudevents+json";
/// Canal del NOTIFY del outbox (migración `00002`).
const CANAL_OUTBOX: &str = "sv_outbox";

/// El evento no cumple el contrato (`contratos/eventos/_comun/sobre.v1.schema.json`).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("eventos: sobre inválido: {0}")]
pub struct SobreInvalido(String);

/// Fallo de [`encolar`].
#[derive(Debug, thiserror::Error)]
pub enum ErrorEncolar {
    /// El evento no cumple el contrato; no se escribió nada.
    #[error(transparent)]
    Sobre(#[from] SobreInvalido),
    /// La base de datos rechazó el INSERT.
    #[error("eventos: insertar en outbox: {0}")]
    Datos(#[from] sqlx::Error),
}

/// Evento por encolar. [`encolar`] completa el sobre: el tenant sale siempre de
/// la transacción.
#[derive(Clone, Debug)]
pub struct EventoNuevo {
    /// `pe.sisventas.<contexto>.<Evento>.v<N>`.
    pub tipo: String,
    /// Id del agregado (`subject`).
    pub agregado: Uuid,
    /// Versión del agregado tras el cambio (≥ 1).
    pub version_agregado: i64,
    /// Contenido.
    pub data: Map<String, Value>,
    /// Vacío: la del evento que se procesa o el propio id.
    pub correlacion: Option<Uuid>,
}

impl EventoNuevo {
    /// Arma un evento; `data` se serializa a JSON y debe ser un objeto.
    ///
    /// # Errors
    /// [`SobreInvalido`] si `data` no se puede serializar o no es un objeto.
    pub fn nuevo(
        tipo: &str,
        agregado: Uuid,
        version_agregado: i64,
        data: &impl Serialize,
    ) -> Result<Self, SobreInvalido> {
        match serde_json::to_value(data) {
            Ok(Value::Object(data)) => Ok(Self {
                tipo: tipo.to_owned(),
                agregado,
                version_agregado,
                data,
                correlacion: None,
            }),
            Ok(_) => Err(SobreInvalido("data no es un objeto JSON".into())),
            Err(e) => Err(SobreInvalido(format!("data: {e}"))),
        }
    }
}

/// Evento con su sobre CloudEvents 1.0 completo y válido.
#[derive(Clone, Debug, PartialEq)]
pub struct Evento {
    /// UUIDv7: clave de deduplicación (`Nats-Msg-Id`).
    pub id: Uuid,
    /// `/sisventas/<servicio>`.
    pub origen: String,
    /// `pe.sisventas.<contexto>.<Evento>.v<N>`.
    pub tipo: String,
    /// Id del agregado (`subject`).
    pub agregado: Uuid,
    /// Hora UTC del evento.
    pub hora: OffsetDateTime,
    /// Empresa del evento.
    pub tenant: TenantId,
    /// `correlationid`.
    pub correlacion: Uuid,
    /// `causationid`: el evento que lo causó.
    pub causa: Option<Uuid>,
    /// `traceparent` W3C.
    pub traza: String,
    /// Versión del agregado tras el cambio.
    pub version_agregado: i64,
    /// Contenido.
    pub data: Map<String, Value>,
}

/// Forma JSON de [`Evento`].
#[derive(Serialize, Deserialize)]
struct Sobre {
    specversion: String,
    id: Uuid,
    source: String,
    #[serde(rename = "type")]
    tipo: String,
    subject: Uuid,
    #[serde(with = "rfc3339")]
    time: OffsetDateTime,
    datacontenttype: String,
    tenantid: Uuid,
    correlationid: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    causationid: Option<Uuid>,
    traceparent: String,
    aggregateversion: i64,
    data: Map<String, Value>,
}

impl Evento {
    /// Lee un sobre CloudEvents y valida el contrato.
    ///
    /// # Errors
    /// [`SobreInvalido`] con todo lo que no cumple.
    pub fn de_json(json: &[u8]) -> Result<Self, SobreInvalido> {
        let s: Sobre = serde_json::from_slice(json).map_err(|e| SobreInvalido(e.to_string()))?;
        if s.specversion != VERSION_CLOUDEVENTS {
            return Err(SobreInvalido(format!("specversion {:?}", s.specversion)));
        }
        if s.datacontenttype != TIPO_DATA {
            return Err(SobreInvalido(format!(
                "datacontenttype {:?}",
                s.datacontenttype
            )));
        }
        let tenant =
            TenantId::try_from(s.tenantid).map_err(|_| SobreInvalido("tenantid vacío".into()))?;
        let e = Self {
            id: s.id,
            origen: s.source,
            tipo: s.tipo,
            agregado: s.subject,
            hora: s.time.to_offset(UtcOffset::UTC),
            tenant,
            correlacion: s.correlationid,
            causa: s.causationid.filter(|c| !c.is_nil()),
            traza: s.traceparent,
            version_agregado: s.aggregateversion,
            data: s.data,
        };
        e.validar()?;
        Ok(e)
    }

    /// Sobre CloudEvents en JSON.
    ///
    /// # Errors
    /// [`SobreInvalido`] si la hora no se puede escribir en RFC 3339.
    pub fn a_json(&self) -> Result<String, SobreInvalido> {
        serde_json::to_string(&Sobre {
            specversion: VERSION_CLOUDEVENTS.into(),
            id: self.id,
            source: self.origen.clone(),
            tipo: self.tipo.clone(),
            subject: self.agregado,
            time: self.hora.to_offset(UtcOffset::UTC),
            datacontenttype: TIPO_DATA.into(),
            tenantid: self.tenant.uuid(),
            correlationid: self.correlacion,
            causationid: self.causa,
            traceparent: self.traza.clone(),
            aggregateversion: self.version_agregado,
            data: self.data.clone(),
        })
        .map_err(|e| SobreInvalido(e.to_string()))
    }

    /// Lee `data` como `T`.
    ///
    /// # Errors
    /// [`SobreInvalido`] (permanente en un consumidor) si no tiene esa forma.
    pub fn leer<T: DeserializeOwned>(&self) -> Result<T, SobreInvalido> {
        serde_json::from_value(Value::Object(self.data.clone()))
            .map_err(|e| SobreInvalido(format!("data de {}: {e}", self.tipo)))
    }

    fn validar(&self) -> Result<(), SobreInvalido> {
        let mut faltas = Vec::new();
        let mut falta = |mal: bool, texto: String| {
            if mal {
                faltas.push(texto);
            }
        };
        falta(self.id.get_version_num() != 7, "id no es UUIDv7".into());
        falta(
            !self
                .origen
                .strip_prefix("/sisventas/")
                .is_some_and(es_nombre),
            format!("source {:?}", self.origen),
        );
        falta(
            partes_del_tipo(&self.tipo).is_none(),
            format!("type {:?}", self.tipo),
        );
        falta(self.agregado.is_nil(), "subject vacío".into());
        falta(self.correlacion.is_nil(), "correlationid vacío".into());
        falta(
            !traza::es_valida(&self.traza),
            "traceparent inválido".into(),
        );
        falta(self.version_agregado < 1, "aggregateversion < 1".into());
        if faltas.is_empty() {
            Ok(())
        } else {
            Err(SobreInvalido(faltas.join("; ")))
        }
    }
}

/// `[a-z][a-z0-9-]*`
fn es_nombre(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// (contexto, evento, versión) de `pe.sisventas.<contexto>.<Evento>.v<N>`.
fn partes_del_tipo(tipo: &str) -> Option<(&str, &str, &str)> {
    let mut p = tipo.strip_prefix("pe.sisventas.")?.split('.');
    let (contexto, evento, version) = (p.next()?, p.next()?, p.next()?.strip_prefix('v')?);
    let valido = p.next().is_none()
        && es_nombre(contexto)
        && evento.starts_with(|c: char| c.is_ascii_uppercase())
        && evento.chars().all(|c| c.is_ascii_alphanumeric())
        && !version.is_empty()
        && !version.starts_with('0')
        && version.chars().all(|c| c.is_ascii_digit());
    valido.then_some((contexto, evento, version))
}

/// Subject NATS de un tipo (ADR-015 §2):
/// `pe.sisventas.ventas.VentaConfirmada.v1` → `sv.ventas.venta_confirmada.v1`.
///
/// # Errors
/// [`SobreInvalido`] si el tipo no sigue la convención.
pub fn subject_nats(tipo: &str) -> Result<String, SobreInvalido> {
    let (contexto, evento, version) =
        partes_del_tipo(tipo).ok_or_else(|| SobreInvalido(format!("type {tipo:?}")))?;
    Ok(format!("sv.{contexto}.{}.v{version}", snake(evento)))
}

/// `VentaConfirmada` → `venta_confirmada`; `GREEmitida` → `gre_emitida`.
fn snake(s: &str) -> String {
    let mut salida = String::with_capacity(s.len());
    let mut previa: Option<char> = None;
    let mut letras = s.chars().peekable();
    while let Some(c) = letras.next() {
        if c.is_ascii_uppercase()
            && previa.is_some_and(|p| {
                !p.is_ascii_uppercase() || letras.peek().is_some_and(char::is_ascii_lowercase)
            })
        {
            salida.push('_');
        }
        salida.push(c.to_ascii_lowercase());
        previa = Some(c);
    }
    salida
}

/// Escribe `evento` en el outbox dentro de `tx`, la misma transacción que el
/// cambio de negocio (ADR-015 §3). Devuelve el evento con el sobre completo.
///
/// # Errors
/// [`ErrorEncolar`]: sobre inválido o fallo de la base.
pub async fn encolar(tx: &mut TxTenant, evento: EventoNuevo) -> Result<Vec<Evento>, ErrorEncolar> {
    encolar_lote(tx, vec![evento]).await
}

/// [`encolar`] para varios eventos del mismo tenant, en orden y en un solo viaje
/// a la base. Todos o ninguno. El llamador acota el tamaño del lote.
///
/// # Errors
/// [`ErrorEncolar`]: algún sobre inválido (no se escribe nada) o fallo de la base.
pub async fn encolar_lote(
    tx: &mut TxTenant,
    eventos: Vec<EventoNuevo>,
) -> Result<Vec<Evento>, ErrorEncolar> {
    let traza = traza::actual().unwrap_or_else(|| {
        // Sin span válido (OpenTelemetry sin iniciar): una traza nueva, no
        // muestreada, para cumplir el contrato.
        let mut azar = rand::rng();
        format!(
            "00-{:032x}-{:016x}-00",
            azar.random_range(1..=u128::MAX),
            azar.random_range(1..=u64::MAX)
        )
    });
    let mut listos = Vec::with_capacity(eventos.len());
    let (mut ids, mut subjects, mut tipos, mut sobres) = (vec![], vec![], vec![], vec![]);
    for nuevo in eventos {
        let e = completar(tx, nuevo, &traza)?;
        ids.push(e.id);
        subjects.push(subject_nats(&e.tipo)?);
        tipos.push(e.tipo.clone());
        sobres.push(e.a_json()?);
        listos.push(e);
    }
    if listos.is_empty() {
        return Ok(listos);
    }
    // clock_timestamp() (hora del INSERT), no now() (inicio de la transacción):
    // la latencia del outbox no suma lo que dura el cambio de negocio.
    sqlx::query(
        "INSERT INTO outbox (id, tenant_id, subject, tipo, payload, trace_context, creado_en)
         SELECT e.id, $1, e.subject, e.tipo, e.sobre::jsonb, $6, clock_timestamp()
         FROM UNNEST($2::uuid[], $3::text[], $4::text[], $5::text[])
              WITH ORDINALITY AS e (id, subject, tipo, sobre, n)
         ORDER BY e.n",
    )
    .bind(tx.tenant().uuid())
    .bind(ids)
    .bind(subjects)
    .bind(tipos)
    .bind(sobres)
    .bind(traza)
    .execute(&mut **tx)
    .await?;
    Ok(listos)
}

fn completar(tx: &TxTenant, nuevo: EventoNuevo, traza: &str) -> Result<Evento, SobreInvalido> {
    let id = Uuid::now_v7();
    // Un servicio por contexto (R91): el origen es el contexto del tipo.
    let contexto = partes_del_tipo(&nuevo.tipo).map_or("", |(c, _, _)| c);
    let e = Evento {
        id,
        origen: format!("/sisventas/{contexto}"),
        agregado: nuevo.agregado,
        hora: OffsetDateTime::now_utc(),
        tenant: tx.tenant(),
        correlacion: nuevo
            .correlacion
            .or(tx.causa.map(|c| c.correlacion))
            .unwrap_or(id),
        causa: tx.causa.map(|c| c.id),
        traza: traza.to_owned(),
        version_agregado: nuevo.version_agregado,
        data: nuevo.data,
        tipo: nuevo.tipo,
    };
    e.validar()?;
    Ok(e)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod pruebas {
    use super::*;

    #[test]
    fn subjects() {
        for (tipo, subject) in [
            (
                "pe.sisventas.ventas.VentaConfirmada.v1",
                "sv.ventas.venta_confirmada.v1",
            ),
            (
                "pe.sisventas.facturacion.GREEmitida.v2",
                "sv.facturacion.gre_emitida.v2",
            ),
            ("pe.sisventas.a-b.X.v10", "sv.a-b.x.v10"),
        ] {
            assert_eq!(subject_nats(tipo).unwrap(), subject);
        }
        for tipo in [
            "",
            "pe.sisventas.ventas.VentaConfirmada",
            "pe.sisventas.ventas.ventaConfirmada.v1",
            "pe.sisventas.Ventas.Venta.v1",
            "pe.sisventas.ventas.Venta.v0",
            "pe.sisventas.ventas.Venta.v",
            "pe.sisventas.ventas.Venta_X.v1",
            "pe.sisventas.ventas.Venta.v1.x",
            "otro.ventas.Venta.v1",
        ] {
            assert!(subject_nats(tipo).is_err(), "{tipo}");
        }
    }

    fn ejemplo() -> Value {
        serde_json::from_str(include_str!(
            "../../../../contratos/eventos/ping/ejemplos/PingRegistrado.v1.json"
        ))
        .unwrap()
    }

    #[test]
    fn el_ejemplo_del_contrato_va_y_vuelve() {
        let e = Evento::de_json(ejemplo().to_string().as_bytes()).unwrap();
        let vuelta: Value = serde_json::from_str(&e.a_json().unwrap()).unwrap();
        assert_eq!(vuelta, ejemplo());
    }

    #[test]
    fn rechaza_sobres_fuera_del_contrato() {
        for (campo, valor) in [
            ("specversion", "0.3".into()),
            ("id", "4bf92f35-77b3-4da6-a3ce-929d0e0e4736".into()),
            ("id", Value::Null),
            ("source", "ping".into()),
            ("type", "PingRegistrado".into()),
            ("subject", Uuid::nil().to_string().into()),
            ("time", "ayer".into()),
            ("datacontenttype", "text/plain".into()),
            ("tenantid", Uuid::nil().to_string().into()),
            ("tenantid", Value::Null),
            ("correlationid", Uuid::nil().to_string().into()),
            ("traceparent", "00-x".into()),
            ("aggregateversion", 0.into()),
            ("data", "texto".into()),
        ] {
            let mut v = ejemplo();
            v.as_object_mut().unwrap().insert(campo.into(), valor);
            assert!(
                Evento::de_json(v.to_string().as_bytes()).is_err(),
                "{campo}"
            );
        }
        assert!(Evento::de_json(b"no json").is_err());
        assert!(EventoNuevo::nuevo("x", Uuid::now_v7(), 1, &"texto").is_err());
    }
}
