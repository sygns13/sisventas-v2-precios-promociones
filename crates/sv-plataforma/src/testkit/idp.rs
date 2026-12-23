use std::{
    collections::BTreeMap,
    sync::{
        Arc, LazyLock, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use aws_lc_rs::{
    encoding::AsDer as _,
    hmac,
    rand::SystemRandom,
    rsa,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair as _, RSA_PKCS1_SHA256},
};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Map, Value, json};
use time::OffsetDateTime;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use crate::auth::{Config, Politica, ROL_PLATAFORMA};

const REALM: &str = "/realms/sisventas";
const AUDIENCE: &str = "sisventas-api";

/// Algoritmo de una clave del [`IdpFalso`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Alg {
    /// RSA de 2048 bits.
    Rs256,
    /// ECDSA P-256.
    Es256,
}

enum Privada {
    Rsa(rsa::KeyPair),
    Ec(EcdsaKeyPair),
}

struct Clave {
    kid: String,
    privada: Privada,
}

impl Clave {
    fn nueva(alg: Alg) -> Self {
        Self {
            kid: Uuid::new_v4().to_string(),
            privada: match alg {
                Alg::Rs256 => Privada::Rsa(rsa::KeyPair::generate(rsa::KeySize::Rsa2048).unwrap()),
                Alg::Es256 => {
                    Privada::Ec(EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING).unwrap())
                }
            },
        }
    }

    fn jwk(&self) -> Value {
        match &self.privada {
            Privada::Rsa(k) => {
                let p = k.public_key();
                json!({"kty": "RSA", "use": "sig", "alg": "RS256", "kid": self.kid,
                       "n": b64(p.modulus().big_endian_without_leading_zero()),
                       "e": b64(p.exponent().big_endian_without_leading_zero())})
            }
            Privada::Ec(k) => {
                // Punto sin comprimir: 0x04 ‖ x ‖ y.
                let p = k.public_key().as_ref();
                json!({"kty": "EC", "use": "sig", "alg": "ES256", "crv": "P-256", "kid": self.kid,
                       "x": b64(&p[1..33]), "y": b64(&p[33..65])})
            }
        }
    }

    fn firmar(&self, claims: &Claims) -> String {
        let azar = SystemRandom::new();
        match &self.privada {
            Privada::Rsa(k) => armar("RS256", Some(&self.kid), claims, |m| {
                let mut f = vec![0; k.public_modulus_len()];
                k.sign(&RSA_PKCS1_SHA256, &azar, m, &mut f).unwrap();
                f
            }),
            Privada::Ec(k) => armar("ES256", Some(&self.kid), claims, |m| {
                k.sign(&azar, m).unwrap().as_ref().to_vec()
            }),
        }
    }
}

fn b64(b: impl AsRef<[u8]>) -> String {
    URL_SAFE_NO_PAD.encode(b)
}

fn armar(
    alg: &str,
    kid: Option<&str>,
    claims: &Claims,
    firmar: impl FnOnce(&[u8]) -> Vec<u8>,
) -> String {
    let mut cab = json!({"alg": alg, "typ": "JWT"});
    if let Some(k) = kid {
        cab["kid"] = k.into();
    }
    let m = format!("{}.{}", b64(cab.to_string()), claims.b64());
    let firma = b64(firmar(m.as_bytes()));
    format!("{m}.{firma}")
}

/// *Claims* de un token de prueba.
#[derive(Clone, Debug)]
pub struct Claims(Map<String, Value>);

impl Claims {
    /// Copia con `clave` = `valor`.
    #[must_use]
    pub fn con(&self, clave: &str, valor: impl Into<Value>) -> Self {
        let mut c = self.clone();
        c.0.insert(clave.to_owned(), valor.into());
        c
    }

    /// Copia sin `clave`.
    #[must_use]
    pub fn sin(&self, clave: &str) -> Self {
        let mut c = self.clone();
        c.0.remove(clave);
        c
    }

    /// Copia con `clave` a `segundos` de ahora (negativo = pasado).
    #[must_use]
    pub fn con_fecha(&self, clave: &str, segundos: i64) -> Self {
        self.con(clave, OffsetDateTime::now_utc().unix_timestamp() + segundos)
    }

    /// Única empresa y sus roles, si es un token de usuario.
    pub(super) fn empresa(&self) -> Option<(Uuid, Vec<String>)> {
        let m = self.0.get("tenant")?.as_object()?;
        let (id, v) = m.iter().next().filter(|_| m.len() == 1)?;
        let roles = v["resource_access"][AUDIENCE]["roles"].as_array()?;
        Some((
            id.parse().ok()?,
            roles
                .iter()
                .filter_map(|r| r.as_str().map(str::to_owned))
                .collect(),
        ))
    }

    fn b64(&self) -> String {
        b64(Value::Object(self.0.clone()).to_string())
    }
}

/// Valor del *claim* `tenant` (R54). Con más de una empresa sirve para probar el
/// rechazo (IDN-R1).
#[must_use]
pub fn claim_tenant(empresas: &[(Uuid, &[&str])]) -> Value {
    let m: BTreeMap<String, Value> = empresas
        .iter()
        .map(|(id, roles)| {
            let grupos: Vec<String> = roles.iter().map(|r| format!("/rol-{r}")).collect();
            let v = json!({"resource_access": {AUDIENCE: {"roles": roles}}, "groups": grupos});
            (id.to_string(), v)
        })
        .collect();
    json!(m)
}

/// Token con `alg: none` y firma vacía.
#[must_use]
pub fn sin_firma(claims: &Claims) -> String {
    armar("none", None, claims, |_| Vec::new())
}

/// Cambia el contenido de `token` conservando cabecera y firma.
#[must_use]
pub fn alterar(token: &str, claims: &Claims) -> String {
    let partes: Vec<&str> = token.split('.').collect();
    format!("{}.{}.{}", partes[0], claims.b64(), partes[2])
}

#[derive(Default)]
struct Estado {
    publicadas: Vec<Arc<Clave>>,
    caido: bool,
}

struct Interno {
    issuer: String,
    estado: Mutex<Estado>,
    peticiones_jwks: AtomicU64,
}

impl Interno {
    fn estado(&self) -> MutexGuard<'_, Estado> {
        self.estado.lock().unwrap()
    }
}

/// IdP falso: *discovery* y JWKS sobre HTTP local, con rotación de claves y
/// tokens con la forma de los de Keycloak. Se apaga al soltarlo.
pub struct IdpFalso {
    interno: Arc<Interno>,
    no_publicada: Clave,
    _servidor: AbortOnDropHandle<()>,
}

/// Clave de cifrado que Keycloak también publica y el verificador debe ignorar.
static CIFRADO: LazyLock<Clave> = LazyLock::new(|| Clave::nueva(Alg::Rs256));

impl IdpFalso {
    /// Levanta el IdP con una clave RS256.
    pub async fn iniciar() -> Self {
        let oyente = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}{REALM}", oyente.local_addr().unwrap());
        let interno = Arc::new(Interno {
            issuer,
            estado: Mutex::default(),
            peticiones_jwks: AtomicU64::new(0),
        });
        let rutas = Router::new()
            .route(
                &format!("{REALM}/.well-known/openid-configuration"),
                get(discovery),
            )
            .route(
                &format!("{REALM}/protocol/openid-connect/certs"),
                get(certs),
            )
            .with_state(Arc::clone(&interno));
        let servidor = tokio::spawn(async move { axum::serve(oyente, rutas).await.unwrap() });
        let idp = Self {
            interno,
            no_publicada: Clave::nueva(Alg::Rs256),
            _servidor: AbortOnDropHandle::new(servidor),
        };
        idp.rotar(Alg::Rs256);
        idp
    }

    /// Configuración del verificador para este IdP. `refresco_min` es de 1 ms
    /// para que una rotación se vea al instante.
    #[must_use]
    pub fn config(&self, politica: Politica) -> Config {
        Config {
            refresco_min: Duration::from_millis(1),
            ..Config::nueva(&self.interno.issuer, politica)
        }
    }

    /// `iss` de los tokens.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.interno.issuer
    }

    /// URL del JWKS.
    #[must_use]
    pub fn jwks_url(&self) -> String {
        format!("{}/protocol/openid-connect/certs", self.interno.issuer)
    }

    /// Publica una clave nueva y firma con ella desde ahora. La anterior sigue
    /// publicada. Devuelve su `kid`.
    pub fn rotar(&self, alg: Alg) -> String {
        let c = Arc::new(Clave::nueva(alg));
        let kid = c.kid.clone();
        self.interno.estado().publicadas.push(c);
        kid
    }

    /// Deja de publicar todas las claves salvo la activa.
    pub fn retirar_anteriores(&self) {
        let mut e = self.interno.estado();
        let ultima = e.publicadas.pop();
        e.publicadas = ultima.into_iter().collect();
    }

    /// Simula el IdP caído (responde 503).
    pub fn caer(&self, caido: bool) {
        self.interno.estado().caido = caido;
    }

    /// Descargas del JWKS recibidas.
    #[must_use]
    pub fn peticiones_jwks(&self) -> u64 {
        self.interno.peticiones_jwks.load(Ordering::SeqCst)
    }

    fn base(&self, azp: &str) -> Claims {
        let Value::Object(m) = json!({
            "iss": self.interno.issuer, "aud": [AUDIENCE, "account"], "sub": Uuid::new_v4(),
            "typ": "Bearer", "azp": azp,
        }) else {
            unreachable!()
        };
        Claims(m).con_fecha("iat", 0).con_fecha("exp", 600)
    }

    /// Token de un usuario con una empresa y sus roles en ella.
    #[must_use]
    pub fn usuario(&self, tenant: Uuid, roles: &[&str]) -> Claims {
        self.base("sisventas-spa")
            .con("tenant", claim_tenant(&[(tenant, roles)]))
            .con("roles", json!([]))
            .con("email", "usuario@empresa.test")
    }

    /// Token de un platform-admin (sin empresa).
    #[must_use]
    pub fn plataforma(&self) -> Claims {
        self.base("sisventas-spa")
            .con("roles", json!([ROL_PLATAFORMA]))
    }

    /// Token `client_credentials` de la cuenta `azp`.
    #[must_use]
    pub fn servicio(&self, azp: &str) -> Claims {
        self.base(azp).con("client_id", azp)
    }

    fn activa(&self) -> Arc<Clave> {
        Arc::clone(self.interno.estado().publicadas.last().unwrap())
    }

    /// Firma con la clave activa.
    #[must_use]
    pub fn firmar(&self, claims: &Claims) -> String {
        self.activa().firmar(claims)
    }

    /// Firma con una clave que nunca aparece en el JWKS.
    #[must_use]
    pub fn firmar_no_publicada(&self, claims: &Claims) -> String {
        self.no_publicada.firmar(claims)
    }

    /// HS256 con la clave pública activa como secreto y su `kid`: el ataque de
    /// confusión de algoritmo.
    #[must_use]
    pub fn confusion_de_clave(&self, claims: &Claims) -> String {
        let c = self.activa();
        let der = match &c.privada {
            Privada::Rsa(k) => k.public_key().as_der().unwrap().as_ref().to_vec(),
            Privada::Ec(k) => k.public_key().as_der().unwrap().as_ref().to_vec(),
        };
        let clave = hmac::Key::new(hmac::HMAC_SHA256, &der);
        armar("HS256", Some(&c.kid), claims, |m| {
            hmac::sign(&clave, m).as_ref().to_vec()
        })
    }
}

async fn discovery(State(i): State<Arc<Interno>>) -> Response {
    if i.estado().caido {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    Json(json!({
        "issuer": i.issuer,
        "jwks_uri": format!("{}/protocol/openid-connect/certs", i.issuer),
    }))
    .into_response()
}

async fn certs(State(i): State<Arc<Interno>>) -> Response {
    i.peticiones_jwks.fetch_add(1, Ordering::SeqCst);
    let e = i.estado();
    if e.caido {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let mut claves: Vec<Value> = e.publicadas.iter().map(|c| c.jwk()).collect();
    let mut cifrado = CIFRADO.jwk();
    cifrado["use"] = "enc".into();
    cifrado["alg"] = "RSA-OAEP".into();
    claves.push(cifrado);
    Json(json!({ "keys": claves })).into_response()
}
