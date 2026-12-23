//! Conexión a NATS y JetStream.

use std::time::Duration;

use async_nats::{Client, ConnectOptions, connection::State, jetstream};

use crate::{
    config::{Entorno, ErrorConfig},
    salud::Chequeo,
};

/// Configuración; se lee con el prefijo `SV` (`SV_NATS_URL`, `SV_NATS_USER`,
/// `SV_NATS_PASSWORD`).
#[derive(Clone)]
pub struct ConfigNats {
    /// URL del servidor.
    pub url: String,
    /// Usuario y contraseña del servicio.
    pub credenciales: Option<(String, String)>,
}

impl ConfigNats {
    /// Lee la configuración del entorno.
    ///
    /// # Errors
    /// Variables inválidas.
    pub fn desde_entorno(e: Entorno<'_>) -> Result<Self, ErrorConfig> {
        let c = Self {
            url: e.texto("NATS_URL", "nats://nats:4222"),
            credenciales: e
                .opcional("NATS_USER")
                .map(|u| (u, e.texto("NATS_PASSWORD", ""))),
        };
        e.terminar()?;
        Ok(c)
    }
}

/// Conexión a NATS con su contexto JetStream.
#[derive(Clone)]
pub struct ConexionNats {
    /// Cliente.
    pub cliente: Client,
    /// Contexto JetStream.
    pub js: jetstream::Context,
}

impl ConexionNats {
    pub(super) fn conectada(&self) -> bool {
        self.cliente.connection_state() == State::Connected
    }
}

/// Abre la conexión. Si NATS no está disponible no falla: reintenta cada
/// segundo sin límite (el outbox conserva los eventos y [`chequeo`] lo refleja).
///
/// Usar una conexión para el relay y otra para los consumidores (P-PLT-11).
///
/// # Errors
/// URL inválida.
pub async fn conectar(
    nombre: &str,
    cfg: &ConfigNats,
) -> Result<ConexionNats, async_nats::ConnectError> {
    let mut o = ConnectOptions::new()
        .name(nombre)
        .retry_on_initial_connect()
        .connection_timeout(Duration::from_secs(5))
        .reconnect_delay_callback(|_| Duration::from_secs(1))
        .event_callback(|e| async move { tracing::info!(evento = %e, "NATS") });
    if let Some((usuario, clave)) = &cfg.credenciales {
        o = o.user_and_password(usuario.clone(), clave.clone());
    }
    let cliente = o.connect(&cfg.url).await?;
    let js = jetstream::new(cliente.clone());
    Ok(ConexionNats { cliente, js })
}

/// Chequeo `nats` para `/health/ready`.
#[must_use]
pub fn chequeo(c: &ConexionNats) -> Chequeo {
    let c = c.clone();
    Chequeo::nuevo("nats", move || {
        let c = c.clone();
        async move {
            if !c.conectada() {
                return Err("sin conexión a NATS".into());
            }
            c.cliente.flush().await?;
            Ok(())
        }
    })
}
