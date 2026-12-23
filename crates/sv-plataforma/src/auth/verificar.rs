//! Verificador de access tokens.

use std::{collections::HashMap, sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::Algorithm;
use serde::Deserialize;
use serde_json::{Map, Number, Value};
use time::OffsetDateTime;
use tokio_util::sync::{CancellationToken, DropGuard};
use uuid::Uuid;

use super::{Config, ErrorAuth, PREFIJO_SERVICIO, Principal, ROL_PLATAFORMA, jwks::Jwks};
use crate::{salud::Chequeo, tenant::TenantId};

/// Un access token de Keycloak ocupa 1-3 KiB.
const MAX_TOKEN: usize = 16 << 10;

/// Configuración del verificador inválida.
#[derive(Debug, thiserror::Error)]
#[error("auth: configuración inválida: {0}")]
pub struct ErrorVerificador(String);

/// Valida access tokens: firma asimétrica con el JWKS en caché, `iss`, `aud`,
/// vigencia y el *claim* `tenant` con exactamente una empresa (R54). Clonarlo es
/// barato: comparte la caché.
#[derive(Clone)]
pub struct Verificador(Arc<Interno>);

struct Interno {
    cfg: Config,
    algoritmos: Vec<(String, Algorithm)>,
    jwks: Arc<Jwks>,
    /// Detiene el refresco periódico al soltar el último clon.
    _refresco: DropGuard,
}

/// Solo asimétricos: nunca HS* ni none. (Go también admite ES512, que
/// `jsonwebtoken` no implementa; Keycloak usa RS256 o ES256.)
fn algoritmo(nombre: &str) -> Option<Algorithm> {
    Some(match nombre {
        "RS256" => Algorithm::RS256,
        "RS384" => Algorithm::RS384,
        "RS512" => Algorithm::RS512,
        "PS256" => Algorithm::PS256,
        "PS384" => Algorithm::PS384,
        "PS512" => Algorithm::PS512,
        "ES256" => Algorithm::ES256,
        "ES384" => Algorithm::ES384,
        "EdDSA" => Algorithm::EdDSA,
        _ => return None,
    })
}

#[derive(Deserialize)]
struct Cabecera {
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    crit: Option<Value>,
}

/// *Claims* registrados y del realm (`02-identidad` design §2.1).
#[derive(Deserialize)]
struct Claims {
    #[serde(default)]
    iss: Option<String>,
    #[serde(default)]
    sub: Option<String>,
    #[serde(default)]
    aud: Option<Audiencias>,
    #[serde(default)]
    exp: Option<Number>,
    #[serde(default)]
    nbf: Option<Number>,
    #[serde(default)]
    iat: Option<Number>,
    #[serde(default)]
    typ: Option<String>,
    #[serde(default)]
    azp: Option<String>,
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    roles: Option<Vec<String>>,
    #[serde(default)]
    tenant: Option<Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Audiencias {
    Una(String),
    Varias(Vec<String>),
}

impl Audiencias {
    fn contiene(&self, aud: &str) -> bool {
        match self {
            Self::Una(a) => a == aud,
            Self::Varias(v) => v.iter().any(|a| a == aud),
        }
    }
}

#[derive(Deserialize, Default)]
struct ValorTenant {
    #[serde(default)]
    resource_access: Option<HashMap<String, Option<Acceso>>>,
}

#[derive(Deserialize)]
struct Acceso {
    #[serde(default)]
    roles: Option<Vec<String>>,
}

impl Verificador {
    /// Crea el verificador e intenta cargar el JWKS. Si el IdP no responde no
    /// falla: reintenta en segundo plano y [`Self::chequeo`] informa "no listo".
    ///
    /// # Errors
    /// Configuración inválida, p. ej. un algoritmo simétrico.
    pub async fn nuevo(cfg: Config) -> Result<Self, ErrorVerificador> {
        let mut faltas = Vec::new();
        if cfg.issuer.is_empty() {
            faltas.push("issuer vacío".to_owned());
        }
        if cfg.audience.is_empty() {
            faltas.push("audience vacía".to_owned());
        }
        if cfg.algoritmos.is_empty() {
            faltas.push("sin algoritmos".to_owned());
        }
        if cfg.refresco.is_zero() || cfg.refresco_min.is_zero() {
            faltas.push("refresco del JWKS en cero".to_owned());
        }
        let mut algoritmos = Vec::new();
        for a in &cfg.algoritmos {
            match algoritmo(a) {
                Some(x) => algoritmos.push((a.clone(), x)),
                None => faltas.push(format!("algoritmo {a:?} no permitido (solo asimétricos)")),
            }
        }
        if !faltas.is_empty() {
            return Err(ErrorVerificador(faltas.join("; ")));
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| ErrorVerificador(e.to_string()))?;
        let jwks = Arc::new(Jwks::nuevo(
            http,
            cfg.issuer.clone(),
            cfg.jwks_url.clone(),
            cfg.refresco_min,
        ));
        jwks.refrescar(true).await;

        let parar = CancellationToken::new();
        tokio::spawn({
            let (jwks, parar) = (Arc::clone(&jwks), parar.clone());
            let (refresco, minimo) = (cfg.refresco, cfg.refresco_min);
            async move {
                loop {
                    let espera = if jwks.cargadas() { refresco } else { minimo };
                    tokio::select! {
                        () = parar.cancelled() => return,
                        () = tokio::time::sleep(espera) => jwks.refrescar(true).await,
                    }
                }
            }
        });
        Ok(Self(Arc::new(Interno {
            cfg,
            algoritmos,
            jwks,
            _refresco: parar.drop_guard(),
        })))
    }

    /// Chequeo `jwks` para `/health/ready`: falla mientras no haya claves.
    #[must_use]
    pub fn chequeo(&self) -> Chequeo {
        let jwks = Arc::clone(&self.0.jwks);
        Chequeo::nuevo("jwks", move || {
            let ok = jwks.cargadas();
            async move {
                if ok {
                    Ok(())
                } else {
                    Err(ErrorAuth::Jwks.into())
                }
            }
        })
    }

    /// Valida un access token y devuelve su [`Principal`].
    ///
    /// # Errors
    /// [`ErrorAuth`] con el motivo del rechazo.
    pub async fn verificar(&self, token: &str) -> Result<Principal, ErrorAuth> {
        let mal = |s: &str| ErrorAuth::MalFormado(s.to_owned());
        if token.is_empty() {
            return Err(ErrorAuth::SinToken);
        }
        if token.len() > MAX_TOKEN {
            return Err(mal("demasiado grande"));
        }
        let (mensaje, firma) = token.rsplit_once('.').ok_or_else(|| mal("no es un JWS"))?;
        let (cabecera, cuerpo) = mensaje.split_once('.').ok_or_else(|| mal("no es un JWS"))?;
        if cuerpo.contains('.') {
            return Err(mal("no es un JWS compacto"));
        }
        let b64 = |s: &str, que: &str| URL_SAFE_NO_PAD.decode(s).map_err(|_| mal(que));
        // Se lee sin verificar solo para elegir la clave y dar un motivo preciso.
        let cab: Cabecera =
            serde_json::from_slice(&b64(cabecera, "cabecera")?).map_err(|_| mal("cabecera"))?;
        let nombre = cab.alg.unwrap_or_default();
        let Some((_, alg)) = self.0.algoritmos.iter().find(|(n, _)| *n == nombre) else {
            return Err(ErrorAuth::Algoritmo(nombre));
        };
        let cuerpo = b64(cuerpo, "contenido")?;
        b64(firma, "firma")?;
        // No se admite ninguna extensión crítica (RFC 7515 §4.1.11).
        if cab.crit.is_some() {
            return Err(ErrorAuth::Firma);
        }
        let kid = cab.kid.filter(|k| !k.is_empty()).ok_or(ErrorAuth::Firma)?;
        // Nunca se usa una clave de la cabecera (jwk, jku, x5u): solo el JWKS.
        let clave = self.0.jwks.clave(&kid, &nombre).await?;
        if !jsonwebtoken::crypto::verify(firma, mensaje.as_bytes(), &clave, *alg).unwrap_or(false) {
            return Err(ErrorAuth::Firma);
        }
        let claims: Claims =
            serde_json::from_slice(&cuerpo).map_err(|e| ErrorAuth::MalFormado(e.to_string()))?;
        let expira = self.validar_registrados(&claims)?;
        self.principal(claims, expira)
    }

    /// Mismo orden que Go: `exp` y `sub` presentes, `typ`, `iss`, `aud`, `nbf`,
    /// `exp`, `iat`.
    fn validar_registrados(&self, c: &Claims) -> Result<OffsetDateTime, ErrorAuth> {
        let cfg = &self.0.cfg;
        let mal = |s: &str| ErrorAuth::MalFormado(s.to_owned());
        let fecha = |n: &Option<Number>| match n {
            None => Ok(None),
            Some(n) => segundos(n)
                .and_then(|s| OffsetDateTime::from_unix_timestamp(s).ok())
                .map(Some)
                .ok_or_else(|| mal("fecha fuera de rango")),
        };
        let expira = fecha(&c.exp)?.ok_or_else(|| mal("sin exp"))?;
        let (desde, emitido) = (fecha(&c.nbf)?, fecha(&c.iat)?);
        if c.sub.as_deref().unwrap_or_default().is_empty() {
            return Err(mal("sin sub"));
        }
        // Keycloak: typ = Bearer en el access token (ID, Refresh… en los demás).
        if c.typ
            .as_deref()
            .is_some_and(|t| !t.is_empty() && !t.eq_ignore_ascii_case("Bearer"))
        {
            return Err(mal("typ no es de un access token"));
        }
        let iss = c.iss.as_deref().unwrap_or_default();
        if iss != cfg.issuer {
            return Err(ErrorAuth::Issuer(iss.to_owned()));
        }
        if !c.aud.as_ref().is_some_and(|a| a.contiene(&cfg.audience)) {
            return Err(ErrorAuth::Audiencia);
        }
        let ahora = (cfg.reloj)();
        let futuro = |t: Option<OffsetDateTime>| t.is_some_and(|t| t - ahora > cfg.tolerancia);
        if futuro(desde) {
            return Err(ErrorAuth::NoVigente);
        }
        if ahora - expira > cfg.tolerancia {
            return Err(ErrorAuth::Vencido);
        }
        if futuro(emitido) {
            return Err(ErrorAuth::NoVigente);
        }
        Ok(expira)
    }

    fn principal(&self, c: Claims, expira: OffsetDateTime) -> Result<Principal, ErrorAuth> {
        let cfg = &self.0.cfg;
        let empresas = match c.tenant {
            None => Map::new(),
            Some(Value::Object(m)) => m,
            Some(_) => return Err(ErrorAuth::Tenant("no es un objeto".into())),
        };
        let mut p = Principal {
            sub: c.sub.unwrap_or_default(),
            tenant: None,
            roles: Vec::new(),
            email: c.email.unwrap_or_default(),
            servicio: false,
            cliente: c.azp.unwrap_or_default(),
            permisos: Vec::new(),
            expira,
        };
        let client_id = c.client_id.unwrap_or_default();
        if p.cliente.starts_with(PREFIJO_SERVICIO) {
            // client_id solo viene en tokens client_credentials: sin él es un
            // token de usuario de un cliente svc-*, que no debe darse (R133).
            if client_id != p.cliente {
                return Err(ErrorAuth::Servicio);
            }
            if !empresas.is_empty() {
                return Err(ErrorAuth::Tenant("token de servicio con empresa".into()));
            }
            p.servicio = true;
            p.permisos = cfg.politica.de_servicio(&p.cliente);
            return Ok(p);
        }
        if !client_id.is_empty() {
            return Err(ErrorAuth::Servicio);
        }

        let mut roles = c.roles.unwrap_or_default();
        let plataforma = roles.iter().any(|r| r == ROL_PLATAFORMA);
        let mut empresas = empresas.into_iter();
        match (empresas.next(), empresas.next()) {
            (None, _) if plataforma => {}
            (None, _) => return Err(ErrorAuth::Tenant("sin empresa (IDN-R1)".into())),
            (Some(_), Some(_)) => {
                return Err(ErrorAuth::Tenant("más de una empresa (IDN-R1)".into()));
            }
            (Some(_), None) if plataforma => {
                return Err(ErrorAuth::Tenant(format!("{ROL_PLATAFORMA} con empresa")));
            }
            (Some((id, valor)), None) => {
                let tenant = Uuid::parse_str(&id)
                    .ok()
                    .filter(|u| u.to_string() == id)
                    .and_then(|u| TenantId::try_from(u).ok())
                    .ok_or_else(|| ErrorAuth::Tenant("clave sin UUID canónico".into()))?;
                let valor: Option<ValorTenant> =
                    serde_json::from_value(valor).map_err(|e| ErrorAuth::Tenant(e.to_string()))?;
                p.tenant = Some(tenant);
                roles.extend(
                    valor
                        .and_then(|v| v.resource_access)
                        .and_then(|mut r| r.remove(&cfg.audience))
                        .flatten()
                        .and_then(|a| a.roles)
                        .unwrap_or_default(),
                );
            }
        }
        roles.sort();
        roles.dedup();
        p.permisos = cfg.politica.de_roles(&roles);
        p.roles = roles;
        Ok(p)
    }
}

/// `NumericDate` en segundos; la fracción se descarta.
#[allow(clippy::cast_possible_truncation)] // `as` satura y luego se valida el rango
fn segundos(n: &Number) -> Option<i64> {
    n.as_i64().or_else(|| n.as_f64().map(|f| f as i64))
}

/// Token de una cabecera `Authorization: Bearer <token>` (esquema sin distinguir
/// mayúsculas, RFC 6750 §2.1).
///
/// # Errors
/// [`ErrorAuth::SinToken`] si falta; [`ErrorAuth::MalFormado`] si no es Bearer.
pub fn extraer_bearer(cabecera: Option<&str>) -> Result<&str, ErrorAuth> {
    let h = cabecera
        .filter(|h| !h.is_empty())
        .ok_or(ErrorAuth::SinToken)?;
    match h.split_once(' ') {
        Some((esquema, t)) if esquema.eq_ignore_ascii_case("Bearer") && !t.trim().is_empty() => {
            Ok(t.trim())
        }
        _ => Err(ErrorAuth::MalFormado("Authorization no es Bearer".into())),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    #[test]
    fn bearer() {
        assert_eq!(extraer_bearer(Some("bearer  x ")).unwrap(), "x");
        assert_eq!(extraer_bearer(None), Err(ErrorAuth::SinToken));
        assert_eq!(extraer_bearer(Some("")), Err(ErrorAuth::SinToken));
        for h in ["Basic x", "Bearer", "Bearer  ", "x"] {
            assert!(
                matches!(extraer_bearer(Some(h)), Err(ErrorAuth::MalFormado(_))),
                "{h}"
            );
        }
    }

    #[test]
    fn fechas_numericas() {
        assert_eq!(segundos(&Number::from(5)), Some(5));
        assert_eq!(segundos(&Number::from_f64(5.9).unwrap()), Some(5));
    }
}
