//! Configuración del servicio (prefijo `SV`, como los servicios Go; R439).

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use sv_plataforma::{
    ErrorCaja, auth,
    config::{Entorno, ErrorConfig},
    eventos::ConfigNats,
};

use crate::remotos::Remotos;

/// Configuración para servir.
pub struct Config {
    /// `SV_HTTP_ADDR`: salud y GraphQL (`:8080`).
    pub http: SocketAddr,
    /// `SV_GRPC_ADDR`: gRPC interno (`:9090`).
    pub grpc: SocketAddr,
    /// `SV_PG_DSN_APP`: rol `precios_app` (RLS).
    pub dsn_app: String,
    /// `SV_PG_DSN_OWNER`: rol `precios_owner` (migraciones).
    pub dsn_owner: String,
    /// `SV_PG_DSN_RELAY`: rol `precios_relay` (outbox).
    pub dsn_relay: String,
    /// `SV_PG_CONEXIONES`: máximo del pool de la aplicación.
    pub conexiones: u32,
    /// `SV_MIGRAR_TIMEOUT`.
    pub limite_migrar: Duration,
    /// `SV_APAGADO_GRACIA`: espera de las peticiones en curso al apagar.
    pub gracia: Duration,
    /// `SV_NATS_*`.
    pub nats: ConfigNats,
    /// `SV_IDP_*`.
    pub idp: auth::Config,
    /// `SV_CATALOGO_URL`, `SV_ORGANIZACION_URL` y la cuenta de servicio.
    pub remotos: Arc<Remotos>,
}

impl Config {
    /// Lee la configuración del entorno del proceso.
    ///
    /// # Errors
    /// Faltan variables o son inválidas.
    pub fn desde_entorno() -> Result<Self, ErrorCaja> {
        Self::con_busqueda(|v| std::env::var(v).ok())
    }

    /// Lee la configuración con una función de búsqueda.
    ///
    /// # Errors
    /// Faltan variables o son inválidas.
    pub fn con_busqueda(buscar: impl Fn(&str) -> Option<String> + Copy) -> Result<Self, ErrorCaja> {
        let nats = ConfigNats::desde_entorno(Entorno::con_busqueda("SV", buscar))?;
        let idp = auth::Config::desde_entorno(
            Entorno::con_busqueda("SV_IDP", buscar),
            crate::politica()?,
        )?;
        let remotos = Arc::new(Remotos::con_busqueda(buscar)?);
        let mut e = Entorno::con_busqueda("SV", buscar);
        let c = Self {
            http: escucha(&mut e, "HTTP_ADDR", 8080),
            grpc: escucha(&mut e, "GRPC_ADDR", 9090),
            dsn_app: e.requerida("PG_DSN_APP"),
            dsn_owner: e.requerida("PG_DSN_OWNER"),
            dsn_relay: e.requerida("PG_DSN_RELAY"),
            conexiones: e.leer("PG_CONEXIONES", 10),
            limite_migrar: e.duracion("MIGRAR_TIMEOUT", Duration::from_secs(120)),
            gracia: e.duracion("APAGADO_GRACIA", Duration::from_secs(10)),
            nats,
            idp,
            remotos,
        };
        e.terminar()?;
        Ok(c)
    }
}

/// Dirección donde escuchar. Acepta el formato de Go sin host (`:8080`).
pub fn escucha(e: &mut Entorno<'_>, nombre: &str, puerto: u16) -> SocketAddr {
    let d: Escucha = e.leer(nombre, Escucha((Ipv4Addr::UNSPECIFIED, puerto).into()));
    d.0
}

struct Escucha(SocketAddr);

impl std::str::FromStr for Escucha {
    type Err = std::net::AddrParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.starts_with(':') {
            format!("0.0.0.0{s}").parse().map(Self)
        } else {
            s.parse().map(Self)
        }
    }
}

/// Cuenta de servicio para las llamadas salientes (`SV_IDP_TOKEN_URL`,
/// `SV_IDP_CLIENT_*`; R440).
///
/// # Errors
/// Faltan variables o son inválidas.
pub fn cuenta_de_servicio(
    buscar: impl Fn(&str) -> Option<String>,
) -> Result<auth::ConfigServicio, ErrorConfig> {
    auth::ConfigServicio::desde_entorno(Entorno::con_busqueda("SV_IDP", buscar))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    #[test]
    fn direcciones_y_faltantes() {
        for (texto, espera) in [
            (Some(":81"), Some("0.0.0.0:81")),
            (Some("127.0.0.1:0"), Some("127.0.0.1:0")),
            (None, Some("0.0.0.0:8080")),
            (Some("x"), None),
            (Some(":99999"), None),
        ] {
            let mut e = Entorno::con_busqueda("SV", |_| texto.map(str::to_owned));
            let d = escucha(&mut e, "HTTP_ADDR", 8080);
            assert_eq!(e.terminar().ok().map(|()| d.to_string()).as_deref(), espera);
        }
        assert!(Config::con_busqueda(|_| None).is_err());
    }
}
