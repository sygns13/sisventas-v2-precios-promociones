//! `sv.auth.verificaciones`: mismo nombre y atributos que `libs-go/auth` (R132).

use std::sync::LazyLock;

use opentelemetry::{KeyValue, global, metrics::Counter};

use super::ErrorAuth;

static VERIFICACIONES: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("sv-plataforma/auth")
        .u64_counter("sv.auth.verificaciones")
        .with_description("Tokens verificados: resultado (aceptado, rechazado, no_disponible), motivo y transporte (http, grpc)")
        .build()
});

/// Cuenta una verificación y registra el motivo del rechazo.
pub(super) fn registrar<T>(transporte: &'static str, r: &Result<T, ErrorAuth>) {
    let (resultado, motivo) = match r {
        Ok(_) => ("aceptado", "ok"),
        Err(e @ ErrorAuth::Jwks) => ("no_disponible", e.motivo()),
        Err(e) => ("rechazado", e.motivo()),
    };
    if let Err(error) = r {
        tracing::debug!(motivo, %error, "credencial rechazada");
    }
    VERIFICACIONES.add(
        1,
        &[
            KeyValue::new("resultado", resultado),
            KeyValue::new("motivo", motivo),
            KeyValue::new("transporte", transporte),
        ],
    );
}
