//! Autenticación en `tonic`.

use std::task::{Context, Poll};

use futures_util::future::BoxFuture;
use http::{Request, Response, header::AUTHORIZATION};
use tonic::{Status, server::NamedService};
use tower::{Layer, Service};

use super::{ErrorAuth, Verificador, extraer_bearer, metricas::registrar};

/// Capa que exige un access token válido en el metadato `authorization` y deja el
/// [`super::Principal`] en las extensiones de la petición (`request.extensions()`).
#[derive(Clone)]
pub struct CapaGrpc(Verificador);

impl CapaGrpc {
    /// Capa con el verificador del servicio.
    #[must_use]
    pub fn nueva(v: Verificador) -> Self {
        Self(v)
    }
}

impl<S> Layer<S> for CapaGrpc {
    type Service = ServicioGrpc<S>;

    fn layer(&self, interno: S) -> ServicioGrpc<S> {
        ServicioGrpc {
            interno,
            verificador: self.0.clone(),
        }
    }
}

/// Servicio con la autenticación de [`CapaGrpc`].
#[derive(Clone)]
pub struct ServicioGrpc<S> {
    interno: S,
    verificador: Verificador,
}

impl<S: NamedService> NamedService for ServicioGrpc<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B, R> Service<Request<B>> for ServicioGrpc<S>
where
    S: Service<Request<B>, Response = Response<R>> + Clone + Send + 'static,
    S::Future: Send,
    B: Send + 'static,
    R: Default,
{
    type Response = Response<R>;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Response<R>, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.interno.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<B>) -> Self::Future {
        // El clon nuevo no está listo: se usa el que pasó por poll_ready.
        let clon = self.interno.clone();
        let mut interno = std::mem::replace(&mut self.interno, clon);
        let v = self.verificador.clone();
        Box::pin(async move {
            let token = req
                .headers()
                .get(AUTHORIZATION)
                .map(|h| h.to_str().unwrap_or("?").to_owned());
            let r = match extraer_bearer(token.as_deref()) {
                Ok(t) => v.verificar(t).await,
                Err(e) => Err(e),
            };
            registrar("grpc", &r);
            match r {
                Ok(p) => {
                    if let Some(t) = p.tenant {
                        tracing::Span::current().record("tenant_id", t.to_string());
                    }
                    req.extensions_mut().insert(p);
                    interno.call(req).await
                }
                Err(e) => Ok(Status::from(e).into_http()),
            }
        })
    }
}

impl From<ErrorAuth> for Status {
    fn from(e: ErrorAuth) -> Self {
        match e {
            ErrorAuth::Jwks => Self::unavailable("no se pueden verificar tokens por ahora"),
            ErrorAuth::SinEmpresa | ErrorAuth::Permiso(_) | ErrorAuth::NoServicio => {
                Self::permission_denied("permiso insuficiente")
            }
            ErrorAuth::Vencido => Self::unauthenticated("token vencido"),
            _ => Self::unauthenticated("token inválido o ausente"),
        }
    }
}
