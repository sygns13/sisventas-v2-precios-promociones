//! Token de la cuenta de servicio para llamadas salientes (`client_credentials`,
//! H-IDN-07), equivalente a `libs-go/auth.TokenSource`.

use std::{fmt, time::Duration};

use serde::Deserialize;
use tokio::{sync::Mutex, time::Instant};
use tonic::metadata::{Ascii, MetadataValue};

use crate::config::{Entorno, ErrorConfig};

/// Cuenta de servicio; se lee con el prefijo `SV_IDP`.
#[derive(Clone)]
pub struct ConfigServicio {
    /// `TOKEN_URL` del IdP (dentro de Docker, la interna).
    pub token_url: String,
    /// `CLIENT_ID`: `svc-*`.
    pub client_id: String,
    /// `CLIENT_SECRET`.
    pub client_secret: String,
    /// `CLIENT_MARGEN`: el token se renueva cuando le queda menos que esto.
    pub margen: Duration,
    /// `CLIENT_TIMEOUT` de cada pedido de token.
    pub limite: Duration,
}

impl ConfigServicio {
    /// Lee la configuración del entorno (`Entorno::nuevo("SV_IDP")`).
    ///
    /// # Errors
    /// Faltan variables o son inválidas.
    pub fn desde_entorno(mut e: Entorno<'_>) -> Result<Self, ErrorConfig> {
        let c = Self {
            token_url: e.requerida("TOKEN_URL"),
            client_id: e.requerida("CLIENT_ID"),
            client_secret: e.requerida("CLIENT_SECRET"),
            margen: e.duracion("CLIENT_MARGEN", Duration::from_secs(60)),
            limite: e.duracion("CLIENT_TIMEOUT", Duration::from_secs(10)),
        };
        e.terminar()?;
        Ok(c)
    }
}

impl fmt::Debug for ConfigServicio {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigServicio")
            .field("token_url", &self.token_url)
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

/// No se pudo obtener el token de servicio. Nunca lleva el secreto.
#[derive(Debug, thiserror::Error)]
pub enum ErrorToken {
    /// El IdP no respondió, o su respuesta no se pudo leer.
    #[error("auth: pedir token de servicio: {0}")]
    Idp(#[from] reqwest::Error),
    /// El IdP rechazó la cuenta de servicio.
    #[error("auth: el IdP respondió {0} al pedir el token de servicio")]
    Rechazado(u16),
    /// El token no se puede enviar como metadato.
    #[error("auth: token de servicio mal formado")]
    Invalido,
}

#[derive(Deserialize)]
struct Respuesta {
    access_token: String,
    #[serde(default)]
    expires_in: u64,
}

struct Guardado {
    token: String,
    renovar: Instant,
}

/// Entrega el access token de la cuenta de servicio, en caché hasta `margen`
/// antes de vencer. Los pedidos simultáneos comparten una sola llamada al IdP.
pub struct FuenteToken {
    cfg: ConfigServicio,
    http: reqwest::Client,
    cache: Mutex<Option<Guardado>>,
}

impl FuenteToken {
    /// Crea la fuente; no pide ningún token aún.
    ///
    /// # Errors
    /// Si el cliente HTTP no se puede crear.
    pub fn nueva(cfg: ConfigServicio) -> Result<Self, ErrorToken> {
        // Sin redirecciones: el secreto solo va a la URL configurada.
        let http = reqwest::Client::builder()
            .timeout(cfg.limite)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            cfg,
            http,
            cache: Mutex::new(None),
        })
    }

    /// Access token vigente.
    ///
    /// # Errors
    /// [`ErrorToken`] si el IdP no lo da. Un fallo no se guarda.
    pub async fn token(&self) -> Result<String, ErrorToken> {
        // El candado cubre el pedido: quien espera encuentra el token ya guardado.
        let mut cache = self.cache.lock().await;
        if let Some(g) = cache.as_ref().filter(|g| Instant::now() < g.renovar) {
            return Ok(g.token.clone());
        }
        let pedido = Instant::now();
        let r = self
            .http
            .post(&self.cfg.token_url)
            .basic_auth(&self.cfg.client_id, Some(&self.cfg.client_secret))
            .header(
                http::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body("grant_type=client_credentials")
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(ErrorToken::Rechazado(r.status().as_u16()));
        }
        let r: Respuesta = r.json().await?;
        // Sin expires_in, o más corto que el margen, no queda en caché.
        let util = Duration::from_secs(r.expires_in).saturating_sub(self.cfg.margen);
        *cache = pedido.checked_add(util).map(|renovar| Guardado {
            token: r.access_token.clone(),
            renovar,
        });
        Ok(r.access_token)
    }

    /// Petición gRPC con el token en `authorization`.
    ///
    /// # Errors
    /// Los de [`Self::token`].
    pub async fn peticion<T>(&self, mensaje: T) -> Result<tonic::Request<T>, ErrorToken> {
        let mut valor: MetadataValue<Ascii> = format!("Bearer {}", self.token().await?)
            .parse()
            .map_err(|_| ErrorToken::Invalido)?;
        valor.set_sensitive(true);
        let mut p = tonic::Request::new(mensaje);
        p.metadata_mut().insert("authorization", valor);
        Ok(p)
    }
}
