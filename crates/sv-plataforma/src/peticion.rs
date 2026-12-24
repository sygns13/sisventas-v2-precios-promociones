//! *Span* por petición de `axum` y `tonic`.

use std::task::{Context, Poll};

use futures_util::future::BoxFuture;
use http::{Request, Response};
use tower::{Layer, Service};
use tracing::{Instrument as _, field::Empty};

use crate::eventos::traza;

/// Capa que abre un *span* por petición y continúa la traza de `traceparent`.
/// Declara `tenant_id`, que llena la autenticación: va por fuera de ella.
/// `/health/*` no genera *span*.
#[derive(Clone, Copy, Debug)]
pub struct CapaTraza(&'static str);

impl CapaTraza {
    /// `protocolo`: `http` o `grpc`.
    #[must_use]
    pub fn nueva(protocolo: &'static str) -> Self {
        Self(protocolo)
    }
}

impl<S> Layer<S> for CapaTraza {
    type Service = ServicioTraza<S>;

    fn layer(&self, interno: S) -> ServicioTraza<S> {
        ServicioTraza {
            interno,
            protocolo: self.0,
        }
    }
}

/// Servicio con el *span* de [`CapaTraza`].
#[derive(Clone, Debug)]
pub struct ServicioTraza<S> {
    interno: S,
    protocolo: &'static str,
}

impl<S, B, R> Service<Request<B>> for ServicioTraza<S>
where
    S: Service<Request<B>, Response = Response<R>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.interno.poll_ready(cx)
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let ruta = req.uri().path();
        if ruta.starts_with("/health/") {
            return Box::pin(self.interno.call(req));
        }
        let span = tracing::info_span!(
            "peticion",
            otel.name = format!("{} {ruta}", req.method()),
            otel.kind = "server",
            protocolo = self.protocolo,
            http.response.status_code = Empty,
            tenant_id = Empty,
        );
        if let Some(t) = req
            .headers()
            .get(traza::CABECERA)
            .and_then(|h| h.to_str().ok())
            .filter(|t| traza::es_valida(t))
        {
            traza::continuar(&span, t);
        }
        let futuro = span.in_scope(|| self.interno.call(req));
        let registro = span.clone();
        Box::pin(
            async move {
                let r = futuro.await;
                if let Ok(r) = &r {
                    registro.record("http.response.status_code", r.status().as_u16());
                }
                r
            }
            .instrument(span),
        )
    }
}
