//! Servicio `precios`.
//!
//! ```text
//! precios                              sirve
//! precios salud                        GET /health/ready local (healthcheck del contenedor)
//! precios replicas -tenant <uuid>...   pide a Catálogo y Organización los snapshots de esas empresas
//! ```

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match precios::ejecutar(&args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("precios: {e}");
            ExitCode::FAILURE
        }
    }
}
