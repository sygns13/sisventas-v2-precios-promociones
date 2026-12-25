//! Errores de los comandos y su respuesta HTTP (RFC 9457).

use std::collections::BTreeMap;

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use sv_plataforma::{
    ErrorCaja,
    auth::{self, ErrorAuth},
    eventos::{ErrorEncolar, ErrorManejador, SobreInvalido},
    problema::Problema,
};

/// Mensajes por campo de un 422.
#[derive(Debug, Default)]
pub struct Campos(BTreeMap<String, Vec<String>>);

impl Campos {
    /// `campo: mensaje` de cada uno, en una línea.
    #[must_use]
    pub fn resumen(&self) -> String {
        let r: Vec<String> = self
            .0
            .iter()
            .map(|(c, m)| format!("{c}: {}", m.join(" ")))
            .collect();
        r.join(" ")
    }

    /// Agrega un mensaje al campo.
    pub fn agregar(&mut self, campo: impl Into<String>, mensaje: impl Into<String>) {
        self.0.entry(campo.into()).or_default().push(mensaje.into());
    }

    /// Falla si hay algún mensaje.
    ///
    /// # Errors
    /// [`Error::Validacion`].
    pub fn terminar(self) -> Result<(), Error> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::Validacion(self))
        }
    }
}

/// Fallo de un comando.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Petición mal formada (400).
    #[error("{0}")]
    Peticion(&'static str),
    /// El cuerpo pasa del límite (413).
    #[error("cuerpo demasiado grande")]
    Grande,
    /// Datos inválidos (422).
    #[error("datos inválidos: {0:?}")]
    Validacion(Campos),
    /// El precio no se puede calcular (422).
    #[error("{codigo}: {mensaje}")]
    Calculo {
        /// Del motor o del servicio, como en el gRPC.
        codigo: String,
        /// Campo de la petición al que se atribuye.
        campo: &'static str,
        /// Para el usuario.
        mensaje: &'static str,
    },
    /// No existe en la empresa (404).
    #[error("no encontrado")]
    NoEncontrado,
    /// La versión de `If-Match` ya no es la vigente (412).
    #[error("la versión cambió")]
    Version,
    /// Sin permiso o sin empresa.
    #[error(transparent)]
    Auth(#[from] ErrorAuth),
    /// Catálogo no respondió (503).
    #[error("Catálogo: {0}")]
    Catalogo(ErrorCaja),
    /// Fallo propio (500); el detalle solo va al log.
    #[error("{0}")]
    Interno(ErrorCaja),
}

impl Error {
    /// 422 de un solo campo.
    #[must_use]
    pub fn campo(campo: &str, mensaje: impl Into<String>) -> Self {
        let mut c = Campos::default();
        c.agregar(campo, mensaje);
        Self::Validacion(c)
    }

    /// Respuesta para la petición a `ruta`.
    #[must_use]
    pub fn respuesta(self, ruta: &str) -> Response {
        let p = match self {
            Self::Peticion(d) => Problema::nuevo(StatusCode::BAD_REQUEST, d),
            Self::Grande => Problema::nuevo(
                StatusCode::PAYLOAD_TOO_LARGE,
                "El cuerpo de la petición es demasiado grande.",
            ),
            Self::Validacion(c) => Problema::nuevo(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Revise los campos marcados.",
            )
            .titulado("Datos inválidos")
            .con("errors", json!(c.0)),
            Self::Calculo {
                codigo,
                campo,
                mensaje,
            } => Problema::nuevo(
                StatusCode::UNPROCESSABLE_ENTITY,
                "No se puede calcular el precio.",
            )
            .titulado("Datos inválidos")
            .con("errors", json!({ campo: [mensaje] }))
            .con("codigo", codigo.into()),
            Self::NoEncontrado => Problema::nuevo(StatusCode::NOT_FOUND, "Recurso no encontrado."),
            Self::Version => Problema::nuevo(
                StatusCode::PRECONDITION_FAILED,
                "El recurso cambió desde que lo leyó (If-Match): vuelva a cargarlo.",
            ),
            Self::Auth(e) => return auth::problema(&e, ruta),
            Self::Catalogo(error) => {
                tracing::warn!(%error, "Catálogo no disponible");
                Problema::nuevo(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "No se pudo consultar a Catálogo y la operación no se hizo. Vuelva a intentarlo.",
                )
            }
            Self::Interno(error) => {
                tracing::error!(%error, "error interno");
                Problema::nuevo(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Error interno del servidor.",
                )
            }
        };
        p.en(ruta).into_response()
    }
}

impl From<sqlx::Error> for Error {
    fn from(e: sqlx::Error) -> Self {
        Self::Interno(e.into())
    }
}

impl From<ErrorEncolar> for Error {
    fn from(e: ErrorEncolar) -> Self {
        Self::Interno(e.into())
    }
}

impl From<SobreInvalido> for Error {
    fn from(e: SobreInvalido) -> Self {
        Self::Interno(e.into())
    }
}

impl From<ErrorManejador> for Error {
    fn from(e: ErrorManejador) -> Self {
        Self::Interno(e.into())
    }
}
