//! Réplicas de Catálogo y Organización (ADR-015).
//!
//! Los eventos pueden llegar repetidos o en desorden. Cada fila guarda la
//! versión de su entidad y solo la reemplaza una más nueva; por eso un
//! snapshot y un evento se aplican igual, en cualquier orden.

mod catalogo;
mod organizacion;

use sv_plataforma::eventos::{Consumidor, ErrorManejador, SobreInvalido, subject_nats};

pub use catalogo::{Catalogo, Producto, guardar_productos};
pub use organizacion::Organizacion;

/// Consumidor `precios-catalogo`.
///
/// # Errors
/// Tipo de evento mal formado.
pub fn consumidor_catalogo() -> Result<Consumidor, SobreInvalido> {
    consumidor("CATALOGO", "precios-catalogo", &catalogo::TIPOS)
}

/// Consumidor `precios-organizacion`.
///
/// # Errors
/// Tipo de evento mal formado.
pub fn consumidor_organizacion() -> Result<Consumidor, SobreInvalido> {
    consumidor("ORGANIZACION", "precios-organizacion", &organizacion::TIPOS)
}

fn consumidor(stream: &str, durable: &str, tipos: &[&str]) -> Result<Consumidor, SobreInvalido> {
    Ok(Consumidor {
        subjects: tipos
            .iter()
            .map(|t| subject_nats(t))
            .collect::<Result<_, _>>()?,
        ..Consumidor::nuevo(stream, durable)
    })
}

/// Reintentar no arregla un tipo que el servicio no conoce.
fn desconocido(tipo: &str) -> ErrorManejador {
    ErrorManejador::Permanente(format!("evento sin manejador: {tipo}").into())
}
