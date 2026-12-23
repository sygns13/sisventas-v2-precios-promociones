//! Observabilidad (ADR-020): trazas, métricas y logs por OTLP al *collector*, y
//! logs JSON a la salida estándar con `trace_id`, `span_id`, `request_id` y
//! `tenant_id`. Los campos sensibles se enmascaran (H-PLT-06).
//!
//! `request_id` y `tenant_id` salen de los campos con ese nombre del *span*
//! actual o de sus padres. Los atributos de los *spans* no se enmascaran: no
//! poner en ellos datos personales ni secretos.

use std::{
    fmt,
    sync::{Mutex, OnceLock},
};

use opentelemetry::{
    KeyValue, global,
    logs::{AnyValue, LogRecord as _, Logger as _, LoggerProvider as _, Severity},
    propagation::TextMapCompositePropagator,
    trace::{TraceContextExt as _, TracerProvider as _},
};
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_sdk::{
    Resource,
    logs::{SdkLogger, SdkLoggerProvider},
    metrics::SdkMeterProvider,
    propagation::{BaggagePropagator, TraceContextPropagator},
    trace::SdkTracerProvider,
};
use serde_json::{Map, Value};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tracing::{
    Dispatch, Event, Level, Subscriber,
    dispatcher::WeakDispatch,
    field::{Field, Visit},
    span,
};
use tracing_subscriber::{
    EnvFilter, Layer,
    layer::{Context, SubscriberExt as _},
    registry::LookupSpan,
    util::SubscriberInitExt as _,
};

use crate::{
    ErrorCaja,
    config::{Entorno, ErrorConfig},
};

/// Valor que reemplaza a los campos sensibles.
pub const REDACTADO: &str = "[REDACTADO]";

/// Configuración; se lee con el prefijo `SV`.
#[derive(Clone, Debug)]
pub struct Config {
    /// `SV_OTEL_ENDPOINT`: OTLP gRPC, p. ej. `http://otel-collector:4317`.
    /// Ausente: no se exporta (las trazas igual se generan para propagarlas).
    pub endpoint: Option<String>,
    /// `SV_ENV`.
    pub entorno: String,
    /// `SV_LOG_LEVEL`: `debug`, `info`, `warn` o `error`.
    pub nivel: String,
    /// `SV_VERSION`.
    pub version: String,
}

impl Config {
    /// Lee la configuración del entorno.
    ///
    /// # Errors
    /// Variables inválidas.
    pub fn desde_entorno(e: Entorno<'_>) -> Result<Self, ErrorConfig> {
        let c = Self {
            endpoint: e.opcional("OTEL_ENDPOINT"),
            entorno: e.texto("ENV", "local"),
            nivel: e.texto("LOG_LEVEL", "info"),
            version: e.texto("VERSION", "dev"),
        };
        e.terminar()?;
        Ok(c)
    }
}

/// Proveedores registrados; [`Self::cerrar`] vacía los exportadores.
#[must_use = "sin cerrar() se pierden las últimas trazas, métricas y logs"]
pub struct Observabilidad {
    trazas: SdkTracerProvider,
    metricas: Option<SdkMeterProvider>,
    logs: Option<SdkLoggerProvider>,
}

impl Observabilidad {
    /// Vacía y cierra los exportadores sin bloquear el *runtime*.
    pub async fn cerrar(self) {
        let cierre = tokio::task::spawn_blocking(move || {
            let mut fallos = Vec::new();
            fallos.extend(self.trazas.shutdown().err());
            fallos.extend(self.metricas.and_then(|m| m.shutdown().err()));
            fallos.extend(self.logs.and_then(|l| l.shutdown().err()));
            fallos
        });
        for error in cierre.await.unwrap_or_default() {
            tracing::warn!(%error, "cierre de OpenTelemetry");
        }
    }
}

/// Registra los proveedores globales de OpenTelemetry, el propagador W3C y el
/// *subscriber* de `tracing`. Se llama una vez, dentro del *runtime* de Tokio y
/// antes de usar el resto del crate.
///
/// # Errors
/// Nivel o endpoint inválidos, o `tracing` ya iniciado.
pub fn iniciar(servicio: &str, cfg: &Config) -> Result<Observabilidad, ErrorCaja> {
    let nivel: Level = cfg
        .nivel
        .parse()
        .map_err(|_| format!("SV_LOG_LEVEL inválido: {:?}", cfg.nivel))?;
    let recurso = Resource::builder()
        .with_service_name(servicio.to_owned())
        .with_attributes([
            KeyValue::new("service.version", cfg.version.clone()),
            KeyValue::new("deployment.environment.name", cfg.entorno.clone()),
        ])
        .build();

    let mut trazas = SdkTracerProvider::builder().with_resource(recurso.clone());
    let mut metricas = None;
    let mut logs = None;
    if let Some(url) = &cfg.endpoint {
        // Los exportadores gRPC conectan de forma perezosa: no bloquean aquí.
        trazas = trazas.with_batch_exporter(
            opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .with_endpoint(url)
                .build()?,
        );
        let exportador = opentelemetry_otlp::MetricExporter::builder()
            .with_tonic()
            .with_endpoint(url)
            .build()?;
        metricas = Some(
            SdkMeterProvider::builder()
                .with_resource(recurso.clone())
                .with_periodic_exporter(exportador)
                .build(),
        );
        let exportador = opentelemetry_otlp::LogExporter::builder()
            .with_tonic()
            .with_endpoint(url)
            .build()?;
        logs = Some(
            SdkLoggerProvider::builder()
                .with_resource(recurso)
                .with_batch_exporter(exportador)
                .build(),
        );
    }
    let trazas = trazas.build();

    // Las bibliotecas de red solo desde WARN: si no, exportar un log genera otro.
    let filtro = EnvFilter::try_new(format!(
        "{nivel},h2=warn,hyper=warn,hyper_util=warn,reqwest=warn,rustls=warn,tonic=warn,tower=warn,opentelemetry=warn,opentelemetry_sdk=warn,opentelemetry_otlp=warn,async_nats=warn,sqlx=warn"
    ))?;
    let capa = CapaLogs::nueva(
        std::io::stdout(),
        logs.as_ref().map(|l| l.logger(servicio.to_owned())),
    );
    tracing_subscriber::registry()
        .with(filtro)
        .with(tracing_opentelemetry::layer().with_tracer(trazas.tracer(servicio.to_owned())))
        .with(capa)
        .try_init()?;

    global::set_text_map_propagator(TextMapCompositePropagator::new(vec![
        Box::new(TraceContextPropagator::new()),
        Box::new(BaggagePropagator::new()),
    ]));
    global::set_tracer_provider(trazas.clone());
    if let Some(m) = &metricas {
        global::set_meter_provider(m.clone());
    }
    Ok(Observabilidad {
        trazas,
        metricas,
        logs,
    })
}

/// Capa de `tracing` que escribe cada evento como una línea JSON (mismas claves
/// que `libs-go/obs`: `time`, `level`, `msg`) y lo envía a OpenTelemetry.
pub struct CapaLogs<W> {
    salida: Mutex<W>,
    otel: Option<SdkLogger>,
    despacho: OnceLock<WeakDispatch>,
}

impl<W: std::io::Write + Send + 'static> CapaLogs<W> {
    /// Capa que escribe en `salida` y, si hay `otel`, también lo exporta.
    pub fn nueva(salida: W, otel: Option<SdkLogger>) -> Self {
        Self {
            salida: Mutex::new(salida),
            otel,
            despacho: OnceLock::new(),
        }
    }
}

/// Campos de un *span* que se copian a sus logs.
#[derive(Default)]
struct CamposDeSpan(Map<String, Value>);

const CAMPOS_DE_SPAN: [&str; 2] = ["request_id", "tenant_id"];

impl CamposDeSpan {
    fn agregar(&mut self, campos: Map<String, Value>) {
        for (k, v) in campos {
            if CAMPOS_DE_SPAN.contains(&k.as_str()) {
                self.0.insert(k, v);
            }
        }
    }
}

impl<S, W> Layer<S> for CapaLogs<W>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: std::io::Write + Send + 'static,
{
    fn on_register_dispatch(&self, d: &Dispatch) {
        let _ = self.despacho.set(d.downgrade());
    }

    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        let mut v = Campos::default();
        attrs.record(&mut v);
        let mut campos = CamposDeSpan::default();
        campos.agregar(v.0);
        if let Some(s) = ctx.span(id) {
            s.extensions_mut().insert(campos);
        }
    }

    fn on_record(&self, id: &span::Id, valores: &span::Record<'_>, ctx: Context<'_, S>) {
        let mut v = Campos::default();
        valores.record(&mut v);
        if let Some(s) = ctx.span(id)
            && let Some(campos) = s.extensions_mut().get_mut::<CamposDeSpan>()
        {
            campos.agregar(v.0);
        }
    }

    fn on_event(&self, evento: &Event<'_>, ctx: Context<'_, S>) {
        let mut v = Campos::default();
        evento.record(&mut v);
        let mut campos = v.0;
        let mensaje = match campos.remove("message") {
            Some(Value::String(m)) => m,
            Some(otro) => otro.to_string(),
            None => String::new(),
        };

        let mut contexto = None;
        if let Some(s) = ctx.event_span(evento) {
            // Del más cercano a la raíz: gana el primero que tenga el campo.
            for padre in s.scope() {
                if let Some(c) = padre.extensions().get::<CamposDeSpan>() {
                    for (k, x) in &c.0 {
                        campos.entry(k).or_insert_with(|| x.clone());
                    }
                }
            }
            contexto = self
                .despacho
                .get()
                .and_then(WeakDispatch::upgrade)
                .and_then(|d| tracing_opentelemetry::get_otel_context(&s.id(), &d))
                .map(|c| c.span().span_context().clone())
                .filter(opentelemetry::trace::SpanContext::is_valid);
        }

        let nivel = *evento.metadata().level();
        if let Some(l) = &self.otel {
            let mut r = l.create_log_record();
            r.set_timestamp(std::time::SystemTime::now());
            r.set_severity_text(nivel.as_str());
            r.set_severity_number(severidad(nivel));
            r.set_target(evento.metadata().target());
            r.set_body(AnyValue::from(mensaje.clone()));
            for (k, x) in &campos {
                r.add_attribute(k.clone(), valor_otel(x));
            }
            if let Some(c) = &contexto {
                r.set_trace_context(c.trace_id(), c.span_id(), Some(c.trace_flags()));
            }
            l.emit(r);
        }

        if let Some(c) = &contexto {
            campos.insert("trace_id".into(), c.trace_id().to_string().into());
            campos.insert("span_id".into(), c.span_id().to_string().into());
        }
        let hora = OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_default();
        campos.insert("time".into(), hora.into());
        campos.insert("level".into(), nivel.as_str().into());
        campos.insert("target".into(), evento.metadata().target().into());
        campos.insert("msg".into(), mensaje.into());
        let linea = format!("{}\n", Value::Object(campos));
        if let Ok(mut w) = self.salida.lock() {
            // Sin salida estándar no hay dónde avisar.
            let _ = w.write_all(linea.as_bytes());
        }
    }
}

fn severidad(nivel: Level) -> Severity {
    match nivel {
        Level::ERROR => Severity::Error,
        Level::WARN => Severity::Warn,
        Level::INFO => Severity::Info,
        Level::DEBUG => Severity::Debug,
        Level::TRACE => Severity::Trace,
    }
}

fn valor_otel(v: &Value) -> AnyValue {
    match v {
        Value::Bool(b) => (*b).into(),
        Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => i.into(),
            (None, Some(f)) => f.into(),
            (None, None) => n.to_string().into(),
        },
        Value::String(s) => s.clone().into(),
        otro => otro.to_string().into(),
    }
}

/// Junta los campos de un evento o *span*, ya enmascarados.
#[derive(Default)]
struct Campos(Map<String, Value>);

impl Campos {
    fn poner(&mut self, campo: &Field, valor: impl Into<Value>) {
        let clave = campo.name();
        let valor = if es_sensible(clave) {
            REDACTADO.into()
        } else {
            valor.into()
        };
        self.0.insert(clave.to_owned(), valor);
    }
}

impl Visit for Campos {
    fn record_debug(&mut self, campo: &Field, valor: &dyn fmt::Debug) {
        self.poner(campo, format!("{valor:?}"));
    }
    fn record_str(&mut self, campo: &Field, valor: &str) {
        self.poner(campo, valor);
    }
    fn record_i64(&mut self, campo: &Field, valor: i64) {
        self.poner(campo, valor);
    }
    fn record_u64(&mut self, campo: &Field, valor: u64) {
        self.poner(campo, valor);
    }
    fn record_f64(&mut self, campo: &Field, valor: f64) {
        self.poner(campo, valor);
    }
    fn record_bool(&mut self, campo: &Field, valor: bool) {
        self.poner(campo, valor);
    }
}

/// Se buscan dentro de la clave.
const SUBCADENAS: [&str; 20] = [
    "password",
    "contrasena",
    "contraseña",
    "secret",
    "secreto",
    "token",
    "authorization",
    "cookie",
    "api_key",
    "apikey",
    "private_key",
    "llave",
    "email",
    "correo",
    "documento",
    "telefono",
    "teléfono",
    "celular",
    "direccion",
    "dirección",
];
/// Deben ser una parte completa de la clave: "ruc" no coincide con "estructura".
const SEGMENTOS: [&str; 4] = ["dni", "ruc", "ce", "pasaporte"];

/// Mismas reglas que `libs-go/obs`.
fn es_sensible(clave: &str) -> bool {
    let k = clave.to_lowercase();
    SUBCADENAS.iter().any(|s| k.contains(s))
        || k.split(['_', '.', '-']).any(|s| SEGMENTOS.contains(&s))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod pruebas {
    use std::sync::Arc;

    use opentelemetry_sdk::logs::InMemoryLogExporter;

    use super::*;

    #[derive(Clone, Default)]
    struct Memoria(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Memoria {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn claves_sensibles() {
        for k in [
            "db_password",
            "Authorization",
            "cliente.dni",
            "ruc",
            "Email",
            "teléfono",
        ] {
            assert!(es_sensible(k), "{k}");
        }
        for k in [
            "estructura",
            "proceso",
            "subject",
            "tenant_id",
            "precedencia",
        ] {
            assert!(!es_sensible(k), "{k}");
        }
    }

    #[test]
    fn log_json_con_traza_tenant_y_enmascarado() {
        let memoria = Memoria::default();
        let exportador = InMemoryLogExporter::default();
        let logs = SdkLoggerProvider::builder()
            .with_simple_exporter(exportador.clone())
            .build();
        let trazas = SdkTracerProvider::builder().build();
        let suscriptor = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(trazas.tracer("prueba")))
            .with(CapaLogs::nueva(
                memoria.clone(),
                Some(logs.logger("prueba")),
            ));
        tracing::subscriber::with_default(suscriptor, || {
            let s = tracing::info_span!(
                "a",
                request_id = "r-1",
                tenant_id = tracing::field::Empty,
                otro = 1
            );
            s.record("tenant_id", "t-1");
            let _g = s.entered();
            let _h = tracing::info_span!("b").entered();
            tracing::warn!(cliente.dni = "12345678", intento = 3, ok = true, "hola");
        });

        let texto = String::from_utf8(memoria.0.lock().unwrap().clone()).unwrap();
        let linea: Value = serde_json::from_str(texto.trim()).unwrap();
        assert_eq!(linea["msg"], "hola");
        assert_eq!(linea["level"], "WARN");
        assert_eq!(linea["cliente.dni"], REDACTADO);
        assert_eq!(linea["intento"], 3);
        assert_eq!(linea["request_id"], "r-1");
        assert_eq!(linea["tenant_id"], "t-1");
        assert_eq!(linea["trace_id"].as_str().unwrap().len(), 32);
        assert_eq!(linea["span_id"].as_str().unwrap().len(), 16);
        assert!(linea.get("otro").is_none());

        let emitidos = exportador.get_emitted_logs().unwrap();
        let r = &emitidos.first().unwrap().record;
        assert_eq!(
            r.trace_context().unwrap().trace_id.to_string(),
            linea["trace_id"]
        );
        assert!(!format!("{r:?}").contains("12345678"));
    }

    #[test]
    fn configuracion() {
        let c = Config::desde_entorno(Entorno::con_busqueda("SV", |_| None)).unwrap();
        assert_eq!((c.endpoint, c.nivel.as_str()), (None, "info"));
    }

    #[tokio::test]
    async fn inicia_con_endpoint_y_cierra_sin_collector() {
        let mut c = Config {
            endpoint: Some("http://127.0.0.1:1".into()),
            entorno: "prueba".into(),
            nivel: "ruidoso".into(),
            version: "0".into(),
        };
        assert!(iniciar("prueba", &c).is_err());
        c.nivel = "info".into();
        let obs = iniciar("prueba", &c).unwrap();
        tracing::info!("sin collector");
        assert!(iniciar("prueba", &c).is_err(), "solo se inicia una vez");
        tokio::time::timeout(std::time::Duration::from_secs(30), obs.cerrar())
            .await
            .unwrap();
    }
}
