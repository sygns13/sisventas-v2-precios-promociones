//! Verificación de los access tokens del IdP (ADR-019; `02-identidad` design §5)
//! y autorización por permiso. Mismas reglas y motivos que `libs-go/auth`: lo
//! comprueban los vectores de `contratos/fixtures/auth`.
//!
//! Cada servicio vuelve a validar el JWT aunque venga por Traefik. Las cabeceras
//! `X-*` del borde no deciden nada.
//!
//! - HTTP: [`autenticar`] deja el [`Principal`] en la petición (es un extractor) y
//!   [`exigir`] pide permisos.
//! - gRPC: [`CapaGrpc`] lo deja en las extensiones; el manejador llama a
//!   [`Principal::autorizar`] y, si recibe el tenant, a [`tenant_de_servicio`].
//! - Llamadas salientes: [`FuenteToken`] da el token de la cuenta de servicio.

mod grpc;
mod http;
mod jwks;
mod metricas;
mod politica;
mod servicio;
mod verificar;

use std::time::Duration;

use time::OffsetDateTime;
use uuid::Uuid;

pub use grpc::{CapaGrpc, ServicioGrpc};
pub use http::{Permisos, autenticar, exigir, problema};
pub use politica::{ErrorPolitica, Politica};
pub use servicio::{ConfigServicio, ErrorToken, FuenteToken};
pub use verificar::{ErrorVerificador, Verificador, extraer_bearer};

use crate::{
    config::{Entorno, ErrorConfig},
    tenant::TenantId,
};

/// Rol de realm de los usuarios de plataforma: su token no lleva empresa.
pub const ROL_PLATAFORMA: &str = "platform-admin";
/// Prefijo del `azp` de las cuentas de servicio (R121).
pub const PREFIJO_SERVICIO: &str = "svc-";

/// Configuración del verificador; se lee con el prefijo `SV_IDP`.
#[derive(Clone, Debug)]
pub struct Config {
    /// `ISSUER`: `iss` esperado (URL pública del realm).
    pub issuer: String,
    /// `AUDIENCE`: debe estar en `aud`; también es el cliente cuyos roles se leen.
    pub audience: String,
    /// `LEEWAY`: tolerancia de reloj para `exp`, `nbf` e `iat`.
    pub tolerancia: Duration,
    /// `ALGS`: algoritmos permitidos, solo asimétricos.
    pub algoritmos: Vec<String>,
    /// `JWKS_URL`: URL interna del JWKS. Ausente = la de la *discovery*.
    pub jwks_url: Option<String>,
    /// `JWKS_REFRESCO`: refresco periódico.
    pub refresco: Duration,
    /// `JWKS_REFRESCO_MIN`: mínimo entre descargas por un `kid` desconocido.
    pub refresco_min: Duration,
    /// Permisos por rol y cuenta de servicio. Vacía = ninguno.
    pub politica: Politica,
    /// Reloj para `exp`, `nbf` e `iat` (se cambia en pruebas).
    pub reloj: fn() -> OffsetDateTime,
}

impl Config {
    /// Configuración con los valores por defecto de la plataforma.
    #[must_use]
    pub fn nueva(issuer: &str, politica: Politica) -> Self {
        Self {
            issuer: issuer.to_owned(),
            audience: "sisventas-api".into(),
            tolerancia: Duration::from_secs(30),
            algoritmos: vec!["RS256".into(), "ES256".into()],
            jwks_url: None,
            refresco: Duration::from_secs(15 * 60),
            refresco_min: Duration::from_secs(30),
            politica,
            reloj: OffsetDateTime::now_utc,
        }
    }

    /// Lee la configuración del entorno (`Entorno::nuevo("SV_IDP")`).
    ///
    /// # Errors
    /// Falta `ISSUER` o hay variables inválidas.
    pub fn desde_entorno(mut e: Entorno<'_>, politica: Politica) -> Result<Self, ErrorConfig> {
        let base = Self::nueva(&e.requerida("ISSUER"), politica);
        let c = Self {
            audience: e.texto("AUDIENCE", &base.audience),
            tolerancia: e.duracion("LEEWAY", base.tolerancia),
            algoritmos: e.lista("ALGS", &["RS256", "ES256"]),
            jwks_url: e.opcional("JWKS_URL"),
            refresco: e.duracion("JWKS_REFRESCO", base.refresco),
            refresco_min: e.duracion("JWKS_REFRESCO_MIN", base.refresco_min),
            ..base
        };
        e.terminar()?;
        Ok(c)
    }
}

/// Sujeto autenticado de una petición.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    /// `sub`.
    pub sub: String,
    /// La única empresa del token. Vacío en platform-admin y cuentas de servicio.
    pub tenant: Option<TenantId>,
    /// Roles en la empresa ∪ roles de realm; ordenados, sin repetir.
    pub roles: Vec<String>,
    /// Correo, o vacío.
    pub email: String,
    /// Token `client_credentials` de una cuenta `svc-*`.
    pub servicio: bool,
    /// `azp`: cliente OIDC que pidió el token.
    pub cliente: String,
    /// Permisos que concede la [`Politica`]; ordenados, sin repetir.
    pub permisos: Vec<String>,
    /// `exp` del token.
    pub expira: OffsetDateTime,
}

impl Principal {
    /// Comprueba que tenga todos los permisos. Un usuario sin empresa
    /// (platform-admin) tampoco pasa: todas las APIs son de empresa (H-IDN-01).
    ///
    /// # Errors
    /// [`ErrorAuth::SinEmpresa`] o [`ErrorAuth::Permiso`].
    pub fn autorizar(&self, permisos: &[&str]) -> Result<(), ErrorAuth> {
        if !self.servicio && self.tenant.is_none() {
            return Err(ErrorAuth::SinEmpresa);
        }
        match permisos
            .iter()
            .find(|&&p| !self.permisos.iter().any(|x| x == p))
        {
            Some(p) => Err(ErrorAuth::Permiso((*p).to_owned())),
            None => Ok(()),
        }
    }

    /// Empresa del usuario.
    ///
    /// # Errors
    /// [`ErrorAuth::SinEmpresa`] si el token no lleva empresa.
    pub fn empresa(&self) -> Result<TenantId, ErrorAuth> {
        self.tenant.ok_or(ErrorAuth::SinEmpresa)
    }
}

/// Tenant de una llamada de servicio a servicio, que viaja como parámetro
/// (`02-identidad` design §6.3). Un usuario nunca elige su tenant (IDN-R2).
///
/// # Errors
/// [`ErrorAuth::NoServicio`] si no es una cuenta de servicio;
/// [`ErrorAuth::Tenant`] si el tenant es nulo.
pub fn tenant_de_servicio(p: &Principal, tenant: Uuid) -> Result<TenantId, ErrorAuth> {
    if !p.servicio {
        return Err(ErrorAuth::NoServicio);
    }
    TenantId::try_from(tenant).map_err(|e| ErrorAuth::Tenant(e.to_string()))
}

/// Error de verificación o de autorización.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ErrorAuth {
    /// Sin cabecera `Authorization`.
    #[error("auth: sin token")]
    SinToken,
    /// No es un JWT de acceso bien formado.
    #[error("auth: token mal formado: {0}")]
    MalFormado(String),
    /// Algoritmo no permitido.
    #[error("auth: algoritmo no permitido: {0}")]
    Algoritmo(String),
    /// El JWKS no tiene esa clave.
    #[error("auth: kid desconocido: {0}")]
    KidDesconocido(String),
    /// Firma inválida.
    #[error("auth: firma inválida")]
    Firma,
    /// `exp` pasado.
    #[error("auth: token vencido")]
    Vencido,
    /// `nbf` o `iat` futuros.
    #[error("auth: token aún no vigente")]
    NoVigente,
    /// `iss` incorrecto.
    #[error("auth: iss incorrecto: {0}")]
    Issuer(String),
    /// `aud` incorrecto.
    #[error("auth: aud incorrecto")]
    Audiencia,
    /// *Claim* `tenant` inválido.
    #[error("auth: claim tenant inválido: {0}")]
    Tenant(String),
    /// Token de cuenta de servicio mal formado (R133).
    #[error("auth: token de servicio inválido")]
    Servicio,
    /// Nunca se cargó el JWKS: no es culpa del cliente (503).
    #[error("auth: JWKS no disponible")]
    Jwks,
    /// Falta la capa de autenticación en la ruta.
    #[error("auth: petición sin principal (falta la capa de auth)")]
    SinPrincipal,
    /// El principal no tiene empresa.
    #[error("auth: el principal no tiene empresa")]
    SinEmpresa,
    /// Falta un permiso.
    #[error("auth: permiso insuficiente: falta {0}")]
    Permiso(String),
    /// Solo una cuenta de servicio puede indicar el tenant.
    #[error("auth: solo una cuenta de servicio puede indicar el tenant")]
    NoServicio,
}

impl ErrorAuth {
    /// Etiqueta estable para métricas, igual que `auth.Motivo` de Go.
    #[must_use]
    pub fn motivo(&self) -> &'static str {
        match self {
            Self::SinToken => "sin_token",
            Self::MalFormado(_) => "mal_formado",
            Self::Algoritmo(_) => "algoritmo",
            Self::KidDesconocido(_) => "kid_desconocido",
            Self::Firma => "firma",
            Self::Vencido => "vencido",
            Self::NoVigente => "no_vigente",
            Self::Issuer(_) => "issuer",
            Self::Audiencia => "audiencia",
            Self::Tenant(_) => "tenant",
            Self::Servicio => "servicio",
            Self::Jwks => "jwks",
            Self::SinPrincipal => "sin_principal",
            Self::SinEmpresa => "sin_empresa",
            Self::Permiso(_) => "permiso",
            Self::NoServicio => "no_servicio",
        }
    }
}
