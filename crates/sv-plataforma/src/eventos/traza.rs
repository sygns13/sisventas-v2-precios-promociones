//! Contexto de traza W3C (`traceparent`) entre outbox, NATS y consumidor.

use std::collections::HashMap;

use opentelemetry::{Context, propagation::TextMapPropagator as _};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

pub(super) const CABECERA: &str = "traceparent";

/// `traceparent` del *span* actual, si OpenTelemetry está iniciado.
pub(super) fn actual() -> Option<String> {
    let mut m = HashMap::new();
    TraceContextPropagator::new().inject_context(&Span::current().context(), &mut m);
    m.remove(CABECERA)
}

/// Hace que `span` continúe la traza remota de `traceparent` (si es válido).
pub(super) fn continuar(span: &Span, traceparent: &str) {
    let m = HashMap::from([(CABECERA.to_owned(), traceparent.to_owned())]);
    let padre = TraceContextPropagator::new().extract_with_context(&Context::new(), &m);
    // Solo falla sin OpenTelemetry o con el span ya iniciado: queda sin padre.
    let _ = span.set_parent(padre);
}

/// `^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`
pub(super) fn es_valida(t: &str) -> bool {
    let hex = |s: &str, n| {
        s.len() == n
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    let partes: Vec<&str> = t.split('-').collect();
    matches!(partes[..], [v, traza, span, banderas]
        if hex(v, 2) && hex(traza, 32) && hex(span, 16) && hex(banderas, 2))
}
