//! Caché en memoria de las claves públicas del IdP (`02-identidad` design §4).

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use futures_util::{
    FutureExt as _,
    future::{BoxFuture, Shared},
};
use jsonwebtoken::{DecodingKey, jwk::Jwk};
use serde::Deserialize;
use serde_json::Value;
use tokio::time::Instant;

use super::ErrorAuth;
use crate::ErrorCaja;

/// *Discovery* y JWKS: 1 MiB como máximo.
const MAX_RESPUESTA: usize = 1 << 20;
const LIMITE_DESCARGA: Duration = Duration::from_secs(10);

type Descarga = Shared<BoxFuture<'static, bool>>;

/// Carga al iniciar, refresco periódico y refresco al ver un `kid` desconocido,
/// como máximo uno cada `refresco_min`. Si el IdP no responde se siguen usando
/// las claves cargadas (IDN-NF5).
pub(super) struct Jwks {
    http: reqwest::Client,
    issuer: String,
    refresco_min: Duration,
    estado: Mutex<Estado>,
}

#[derive(Default)]
struct Estado {
    /// `jwks_uri`; vacía hasta la *discovery*.
    url: Option<String>,
    claves: HashMap<String, Vec<Clave>>,
    /// Última descarga intentada.
    intento: Option<Instant>,
    /// Descarga en curso, que comparten todas las peticiones que la esperan.
    descarga: Option<Descarga>,
}

struct Clave {
    alg: Option<String>,
    clave: Arc<DecodingKey>,
}

impl Jwks {
    pub(super) fn nuevo(
        http: reqwest::Client,
        issuer: String,
        url: Option<String>,
        refresco_min: Duration,
    ) -> Self {
        Self {
            http,
            issuer,
            refresco_min,
            estado: Mutex::new(Estado {
                url,
                ..Estado::default()
            }),
        }
    }

    fn estado(&self) -> MutexGuard<'_, Estado> {
        // Ninguna sección crítica puede dejar el estado a medias.
        self.estado.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn cargadas(&self) -> bool {
        !self.estado().claves.is_empty()
    }

    /// Clave pública para `kid` y `alg`; si no está, refresca y vuelve a buscar.
    pub(super) async fn clave(
        self: &Arc<Self>,
        kid: &str,
        alg: &str,
    ) -> Result<Arc<DecodingKey>, ErrorAuth> {
        if let Some(k) = self.buscar(kid, alg) {
            return Ok(k);
        }
        self.refrescar(false).await;
        match self.buscar(kid, alg) {
            Some(k) => Ok(k),
            None if self.cargadas() => Err(ErrorAuth::KidDesconocido(kid.to_owned())),
            None => Err(ErrorAuth::Jwks),
        }
    }

    fn buscar(&self, kid: &str, alg: &str) -> Option<Arc<DecodingKey>> {
        self.estado()
            .claves
            .get(kid)?
            .iter()
            .find(|k| k.alg.as_deref().is_none_or(|a| a == alg))
            .map(|k| Arc::clone(&k.clave))
    }

    /// Descarga el JWKS o espera la descarga en curso. Sin `forzar` respeta
    /// `refresco_min`. La descarga sigue aunque se vaya quien la inició.
    pub(super) async fn refrescar(self: &Arc<Self>, forzar: bool) {
        let descarga = {
            let mut e = self.estado();
            if let Some(d) = &e.descarga {
                d.clone()
            } else {
                let limitado = e.intento.is_some_and(|t| t.elapsed() < self.refresco_min);
                if limitado && !forzar {
                    return;
                }
                e.intento = Some(Instant::now());
                let jwks = Arc::clone(self);
                let tarea = tokio::spawn(async move { jwks.descargar().await });
                let d: Descarga = async move { tarea.await.is_ok() }.boxed().shared();
                e.descarga = Some(d.clone());
                d
            }
        };
        descarga.await;
    }

    async fn descargar(&self) {
        let r = match tokio::time::timeout(LIMITE_DESCARGA, self.obtener()).await {
            Ok(r) => r,
            Err(e) => Err(e.into()),
        };
        let mut e = self.estado();
        e.descarga = None;
        match r {
            Ok(claves) => e.claves = claves,
            Err(error) => {
                drop(e);
                tracing::warn!(%error, "no se pudo refrescar el JWKS; se siguen usando las claves en caché");
            }
        }
    }

    async fn obtener(&self) -> Result<HashMap<String, Vec<Clave>>, ErrorCaja> {
        let conocida = self.estado().url.clone();
        let url = if let Some(u) = conocida {
            u
        } else {
            let u = self.descubrir().await?;
            self.estado().url = Some(u.clone());
            u
        };
        #[derive(Deserialize)]
        struct Conjunto {
            keys: Vec<Value>,
        }
        let conjunto: Conjunto = self.json(&url).await?;
        let mut claves: HashMap<String, Vec<Clave>> = HashMap::new();
        for k in conjunto.keys {
            if let Some((kid, clave)) = leer_clave(&k) {
                claves.entry(kid).or_default().push(clave);
            }
        }
        if claves.is_empty() {
            return Err(format!("jwks: {url} no trae claves de firma").into());
        }
        Ok(claves)
    }

    async fn descubrir(&self) -> Result<String, ErrorCaja> {
        #[derive(Deserialize)]
        struct Documento {
            issuer: String,
            jwks_uri: String,
        }
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.issuer.trim_end_matches('/')
        );
        let d: Documento = self.json(&url).await?;
        if d.issuer != self.issuer {
            return Err(format!(
                "discovery: issuer {:?}, se esperaba {:?}",
                d.issuer, self.issuer
            )
            .into());
        }
        if d.jwks_uri.is_empty() {
            return Err("discovery: sin jwks_uri".into());
        }
        Ok(d.jwks_uri)
    }

    async fn json<T: for<'a> Deserialize<'a>>(&self, url: &str) -> Result<T, ErrorCaja> {
        let mut r = self
            .http
            .get(url)
            .header("Accept", "application/json")
            .send()
            .await?;
        if r.status() != reqwest::StatusCode::OK {
            return Err(format!("GET {url}: estado {}", r.status()).into());
        }
        let mut cuerpo = Vec::new();
        while let Some(trozo) = r.chunk().await? {
            if cuerpo.len().saturating_add(trozo.len()) > MAX_RESPUESTA {
                return Err(format!("GET {url}: respuesta demasiado grande").into());
            }
            cuerpo.extend_from_slice(&trozo);
        }
        Ok(serde_json::from_slice(&cuerpo)?)
    }
}

/// Clave de firma de un JWK. Descarta las de cifrado (la RSA-OAEP de Keycloak),
/// las simétricas y las que no se entienden.
fn leer_clave(v: &Value) -> Option<(String, Clave)> {
    let texto = |c: &str| v.get(c).and_then(Value::as_str).filter(|s| !s.is_empty());
    let kid = texto("kid")?;
    if texto("use").is_some_and(|u| u != "sig") || texto("kty") == Some("oct") {
        return None;
    }
    let jwk: Jwk = serde_json::from_value(v.clone()).ok()?;
    let clave = DecodingKey::from_jwk(&jwk).ok()?;
    Some((
        kid.to_owned(),
        Clave {
            alg: texto("alg").map(str::to_owned),
            clave: Arc::new(clave),
        },
    ))
}
