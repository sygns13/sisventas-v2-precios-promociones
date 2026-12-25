//! Réplicas de Catálogo y Organización (ADR-015).
//!
//! Los eventos pueden llegar repetidos o en desorden. Cada fila guarda la
//! versión de su entidad y solo la reemplaza una más nueva; por eso un
//! snapshot y un evento se aplican igual, en cualquier orden.

mod catalogo;
mod organizacion;

use std::collections::BTreeSet;

use sqlx::PgPool;
use sv_plataforma::{
    datos::TxTenant,
    eventos::{Consumidor, ErrorManejador, SobreInvalido, subject_nats},
    tenant::TenantId,
};
use uuid::Uuid;

use crate::{error::Error, remotos::Remotos};

pub use catalogo::{Catalogo, Producto, guardar_productos};
pub use organizacion::Organizacion;

/// Pide a Catálogo los productos que aún no llegaron por eventos y los guarda, sin
/// transacción abierta durante la llamada. Uno que tampoco está ahí sigue faltando.
///
/// # Errors
/// [`Error::Catalogo`] o los de la base.
pub async fn traer_productos(
    pool: &PgPool,
    catalogo: &Remotos,
    tenant: TenantId,
    ids: impl IntoIterator<Item = Uuid>,
) -> Result<(), Error> {
    let ids: BTreeSet<Uuid> = ids.into_iter().collect();
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    let faltan: Vec<Uuid> = sqlx::query_scalar(
        "SELECT e FROM unnest($1::uuid[]) AS e WHERE NOT EXISTS (SELECT 1 FROM r_productos p WHERE p.id = e)",
    )
    .bind(ids.into_iter().collect::<Vec<_>>())
    .fetch_all(&mut *tx)
    .await?;
    tx.revertir().await?;
    if faltan.is_empty() {
        return Ok(());
    }
    let productos = catalogo
        .productos(tenant, &faltan)
        .await
        .map_err(Error::Catalogo)?;
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    guardar_productos(&mut tx, productos).await?;
    tx.confirmar().await?;
    Ok(())
}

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
