//! Errores HTTP según RFC 9457 (`application/problem+json`).

use axum::{
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Map, Value};

/// Tipo de contenido de RFC 9457.
pub const TIPO_CONTENIDO: &str = "application/problem+json";

/// Detalle de un problema. Nunca lleva datos internos.
#[derive(Clone, Debug)]
pub struct Problema {
    estado: StatusCode,
    titulo: Option<&'static str>,
    detalle: String,
    instancia: Option<String>,
    extensiones: Map<String, Value>,
}

impl Problema {
    /// Problema con estado y explicación para el cliente.
    #[must_use]
    pub fn nuevo(estado: StatusCode, detalle: impl Into<String>) -> Self {
        Self {
            estado,
            titulo: None,
            detalle: detalle.into(),
            instancia: None,
            extensiones: Map::new(),
        }
    }

    /// Título propio; sin él, el texto del estado HTTP.
    #[must_use]
    pub fn titulado(mut self, titulo: &'static str) -> Self {
        self.titulo = Some(titulo);
        self
    }

    /// Ruta de la petición (`instance`).
    #[must_use]
    pub fn en(mut self, ruta: &str) -> Self {
        self.instancia = Some(ruta.to_owned());
        self
    }

    /// Miembro adicional de primer nivel (p. ej. `errors`). Los de RFC 9457 no
    /// se pueden reemplazar.
    #[must_use]
    pub fn con(mut self, clave: &str, valor: Value) -> Self {
        self.extensiones.insert(clave.to_owned(), valor);
        self
    }

    /// Estado HTTP.
    #[must_use]
    pub fn estado(&self) -> StatusCode {
        self.estado
    }
}

impl IntoResponse for Problema {
    fn into_response(self) -> Response {
        let mut doc = self.extensiones;
        let titulo = self
            .titulo
            .or(self.estado.canonical_reason())
            .unwrap_or("Error");
        doc.insert("type".into(), "about:blank".into());
        doc.insert("title".into(), titulo.into());
        doc.insert("status".into(), self.estado.as_u16().into());
        doc.insert("detail".into(), self.detalle.into());
        match self.instancia {
            Some(ruta) => doc.insert("instance".into(), ruta.into()),
            None => doc.remove("instance"),
        };
        let mut r = (self.estado, Value::Object(doc).to_string()).into_response();
        let h = r.headers_mut();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(TIPO_CONTENIDO),
        );
        h.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        r
    }
}
