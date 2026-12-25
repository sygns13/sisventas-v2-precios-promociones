//! Servicio `precios` (06-precios-promociones): listas de precios, promociones,
//! política de descuento y cálculo de importes.
//!
//! - [`servicio`]: arranque y apagado.
//! - [`replicas`]: copias de Catálogo y Organización, mantenidas por eventos.
//! - [`listas`]: listas de precios, ítems y qué precio rige (H-PRE-01).
//! - [`promociones`]: promociones, su vigencia y sus eventos (H-PRE-02).
//! - [`descuentos`]: topes del descuento manual por rol (PRE-R6).
//! - [`condiciones`]: lo que el motor necesita además del precio, en caché.
//! - [`cotizacion`]: cálculo de un documento con los datos de la empresa (H-PRE-03).
//! - [`simulador`]: el precio de una línea, con el mismo cálculo (H-PRE-05).
//! - [`http`]: comandos REST.
//! - [`grpc`]: `sv.precios.v1.MotorPreciosService`, para Ventas y Compras.
//! - [`graphql`]: subgrafo de lectura.
//! - [`remotos`]: llamadas a Catálogo y Organización con el token de servicio.

pub mod condiciones;
pub mod config;
pub mod cotizacion;
pub mod descuentos;
pub mod error;
pub mod graphql;
pub mod grpc;
pub mod http;
pub mod listas;
mod metricas;
pub mod promociones;
pub mod proto;
pub mod remotos;
pub mod replicas;
pub mod servicio;
pub mod simulador;

use std::time::Duration;

use sqlx::migrate::Migrator;
use sv_plataforma::{
    ErrorCaja,
    auth::{ErrorPolitica, Politica},
    config::Entorno,
    obs,
};
use tokio_util::sync::CancellationToken;

/// Migraciones del servicio; las aplica [`servicio::Servicio::preparar`].
pub static MIGRACIONES: Migrator = sqlx::migrate!("../../migrations");

/// Permisos por rol y por cuenta de servicio (`politica.yaml`).
///
/// # Errors
/// Política mal formada.
pub fn politica() -> Result<Politica, ErrorPolitica> {
    Politica::de_yaml(include_str!("../politica.yaml"))
}

/// Ejecuta el comando indicado por los argumentos (sin el nombre del programa).
///
/// # Errors
/// Argumentos o configuración inválidos, o el fallo del comando.
pub async fn ejecutar(args: &[String]) -> Result<(), ErrorCaja> {
    match args.split_first() {
        None => servir().await,
        Some((c, [])) if c == "salud" => salud().await,
        Some((c, resto)) if c == "replicas" => {
            let tenants = remotos::leer_tenants(resto)?;
            let r = remotos::Remotos::desde_entorno()?;
            println!("{}", r.solicitar_snapshots(&tenants).await?);
            Ok(())
        }
        _ => Err("uso: precios [salud | replicas -tenant <uuid>...]".into()),
    }
}

async fn servir() -> Result<(), ErrorCaja> {
    // Primero: las métricas se atan al proveedor global en su primer uso.
    let obs = obs::iniciar(
        servicio::NOMBRE,
        &obs::Config::desde_entorno(Entorno::nuevo("SV"))?,
    )?;
    let cancelar = CancellationToken::new();
    tokio::spawn({
        let cancelar = cancelar.clone();
        async move {
            servicio::senal_de_apagado().await;
            cancelar.cancel();
        }
    });
    let r = async {
        let s = servicio::Servicio::preparar(config::Config::desde_entorno()?).await?;
        s.servir(cancelar).await
    }
    .await;
    if let Err(error) = &r {
        tracing::error!(%error, "terminó con error");
    }
    obs.cerrar().await;
    r
}

/// Consulta `/health/ready` del propio contenedor.
async fn salud() -> Result<(), ErrorCaja> {
    let mut e = Entorno::nuevo("SV");
    let puerto = config::escucha(&mut e, "HTTP_ADDR", 8080).port();
    e.terminar()?;
    reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .no_proxy()
        .build()?
        .get(format!("http://127.0.0.1:{puerto}/health/ready"))
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}
