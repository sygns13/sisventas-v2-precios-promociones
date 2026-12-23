//! Autenticación y permisos en `axum`.

use axum::{
    extract::{FromRequestParts, Request, State},
    http::{HeaderValue, StatusCode, header, request::Parts},
    middleware::Next,
    response::{IntoResponse, Response},
};

use super::{ErrorAuth, Principal, Verificador, extraer_bearer, metricas::registrar};
use crate::problema::Problema;

/// Cabecera que agrega el borde. Solo sirve para trazas (IDN-R2, H-IDN-03).
const X_TENANT_ID: &str = "x-tenant-id";

/// *Middleware* que exige un access token válido y deja el [`Principal`] en la
/// petición. 401 con `WWW-Authenticate`, o 503 si no hay JWKS. Si el *span*
/// actual declara `tenant_id`, lo llena para los logs.
///
/// ```ignore
/// Router::new()
///     .route("/listas", post(crear))
///     .route_layer(from_fn_with_state(Permisos(&["precios:editar"]), exigir))
///     .route_layer(from_fn_with_state(verificador, autenticar))
/// ```
pub async fn autenticar(State(v): State<Verificador>, mut req: Request, next: Next) -> Response {
    let cabecera = req.headers().get(header::AUTHORIZATION);
    let token = extraer_bearer(cabecera.map(|h| h.to_str().unwrap_or("?")));
    let r = match token {
        Ok(t) => v.verificar(t).await,
        Err(e) => Err(e),
    };
    registrar("http", &r);
    let p = match r {
        Ok(p) => p,
        Err(e) => return problema(&e, req.uri().path()),
    };
    let tenant = p.tenant.map(|t| t.to_string()).unwrap_or_default();
    if let Some(h) = req.headers().get(X_TENANT_ID)
        && !h.as_bytes().eq_ignore_ascii_case(tenant.as_bytes())
    {
        tracing::warn!(
            x_tenant_id = %String::from_utf8_lossy(h.as_bytes()).chars().take(64).collect::<String>(),
            tenant_del_principal = tenant,
            sub = p.sub,
            "X-Tenant-Id distinto del tenant del token; se usa el del token"
        );
    }
    tracing::Span::current().record("tenant_id", tenant);
    req.extensions_mut().insert(p);
    next.run(req).await
}

/// Permisos que pide [`exigir`].
#[derive(Clone, Copy, Debug)]
pub struct Permisos(pub &'static [&'static str]);

/// *Middleware* que exige todos los permisos (403). Va después de [`autenticar`].
pub async fn exigir(State(p): State<Permisos>, req: Request, next: Next) -> Response {
    let r = req
        .extensions()
        .get::<Principal>()
        .ok_or(ErrorAuth::SinPrincipal)
        .and_then(|x| x.autorizar(p.0));
    match r {
        Ok(()) => next.run(req).await,
        Err(e) => problema(&e, req.uri().path()),
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Principal {
    type Rejection = Response;

    async fn from_request_parts(partes: &mut Parts, _: &S) -> Result<Self, Response> {
        partes
            .extensions
            .get::<Self>()
            .cloned()
            .ok_or_else(|| problema(&ErrorAuth::SinPrincipal, partes.uri.path()))
    }
}

/// Respuesta RFC 9457 de un error de auth, igual que en Go: 401 si el token falta
/// o no sirve, 403 si no alcanza, 503 sin JWKS.
#[must_use]
pub fn problema(e: &ErrorAuth, ruta: &str) -> Response {
    const REALM: &str = r#"Bearer realm="sisventas""#;
    const INVALIDO: &str = r#"Bearer realm="sisventas", error="invalid_token""#;
    const VENCIDO: &str =
        r#"Bearer realm="sisventas", error="invalid_token", error_description="token vencido""#;
    const INSUFICIENTE: &str = r#"Bearer realm="sisventas", error="insufficient_scope""#;
    let (estado, desafio, detalle) = match e {
        ErrorAuth::Jwks => (
            StatusCode::SERVICE_UNAVAILABLE,
            None,
            "No se pueden verificar tokens por ahora.",
        ),
        ErrorAuth::SinToken | ErrorAuth::SinPrincipal => (
            StatusCode::UNAUTHORIZED,
            Some(REALM),
            "Falta el token (Authorization: Bearer).",
        ),
        ErrorAuth::Vencido => (StatusCode::UNAUTHORIZED, Some(VENCIDO), "El token venció."),
        ErrorAuth::SinEmpresa => (
            StatusCode::FORBIDDEN,
            Some(INSUFICIENTE),
            "Esta operación requiere una empresa activa.",
        ),
        ErrorAuth::Permiso(_) | ErrorAuth::NoServicio => (
            StatusCode::FORBIDDEN,
            Some(INSUFICIENTE),
            "No tiene permiso para esta operación.",
        ),
        _ => (StatusCode::UNAUTHORIZED, Some(INVALIDO), "Token inválido."),
    };
    let mut r = Problema::nuevo(estado, detalle).en(ruta).into_response();
    match desafio {
        Some(d) => r
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static(d)),
        None => r
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("30")),
    };
    r
}
