//! `PreciosSnapshot`: instantánea por páginas para reconstruir réplicas
//! (ADR-015 §7).

use std::mem;

use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::PgPool;
use sv_plataforma::{
    ErrorCaja,
    datos::TxTenant,
    eventos::{EventoNuevo, encolar},
    tenant::TenantId,
};
use uuid::Uuid;

use super::{
    ListaPrecios,
    items::{Precio, texto},
    select_lista,
};
use crate::promociones::{self, Promocion};

const EVENTO: &str = "pe.sisventas.precios.PreciosSnapshot.v1";
/// Ítems por página (contrato): unos 250 KB.
const MAX_ITEMS: i64 = 1000;
/// Bytes de listas y promociones por página. Con los ítems y el sobre queda bajo
/// el límite de mensaje de NATS (1 MB).
const MAX_BYTES: usize = 500 << 10;

/// Fallo de [`solicitar_snapshots`].
#[derive(Debug, thiserror::Error)]
pub enum ErrorSnapshots {
    /// La empresa no existe en Precios; no se encoló nada.
    #[error("tenant {0}: no encontrado")]
    Desconocido(Uuid),
    /// Fallo propio.
    #[error("{0}")]
    Interno(ErrorCaja),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Pagina {
    snapshot_id: Uuid,
    pagina: i64,
    total_paginas: i64,
    #[serde(flatten)]
    grupo: Grupo,
    items: Vec<Precio>,
}

/// Lo que no son ítems de una página.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
struct Grupo {
    listas: Vec<ListaPrecios>,
    promociones: Vec<Promocion>,
}

/// Encola las páginas de cada empresa; vacío = todas. Cada empresa va en su
/// transacción. Devuelve los eventos encolados.
///
/// # Errors
/// [`ErrorSnapshots`].
pub async fn solicitar_snapshots(pool: &PgPool, tenants: &[Uuid]) -> Result<i64, ErrorSnapshots> {
    let interno = |e: ErrorCaja| ErrorSnapshots::Interno(e);
    let todos: Vec<Uuid> = sqlx::query_scalar("SELECT precios_tenants()")
        .fetch_all(pool)
        .await
        .map_err(|e| interno(e.into()))?;
    let pedidos = if tenants.is_empty() {
        todos
    } else {
        if let Some(t) = tenants.iter().find(|t| !todos.contains(t)) {
            return Err(ErrorSnapshots::Desconocido(*t));
        }
        let mut t = tenants.to_vec();
        t.sort_unstable();
        t.dedup();
        t
    };
    let mut total: i64 = 0;
    for t in pedidos {
        let t = TenantId::try_from(t).map_err(|e| interno(e.into()))?;
        total = total.saturating_add(snapshot(pool, t).await.map_err(interno)?);
    }
    Ok(total)
}

/// Todas las páginas ven el mismo estado. Incluye los ítems quitados (`valor`
/// null): quien perdió ese evento también se corrige.
async fn snapshot(pool: &PgPool, tenant: TenantId) -> Result<i64, ErrorCaja> {
    let mut tx = TxTenant::iniciar_instantanea(pool, tenant).await?;
    let listas: Vec<ListaPrecios> = sqlx::query_as(select_lista!("ORDER BY l.id"))
        .fetch_all(&mut *tx)
        .await?;
    let items: i64 = sqlx::query_scalar("SELECT count(*) FROM items_lista")
        .fetch_one(&mut *tx)
        .await?;
    let mut grupos = agrupar(listas, promociones::todas(&mut tx).await?)?;
    // El último grupo va con los primeros ítems.
    let mut ultimas = grupos.pop().unwrap_or_default();
    let previas = i64::try_from(grupos.len())?;
    let total = previas + ((items + MAX_ITEMS - 1) / MAX_ITEMS).max(1);
    let snapshot_id = Uuid::now_v7();
    let mut desde = Uuid::nil();
    let mut grupos = grupos.into_iter();
    for pagina in 1..=total {
        let (grupo, items) = match grupos.next() {
            Some(g) => (g, vec![]),
            None => (
                mem::take(&mut ultimas),
                leer_items(&mut tx, &mut desde).await?,
            ),
        };
        let p = Pagina {
            snapshot_id,
            pagina,
            total_paginas: total,
            grupo,
            items,
        };
        encolar(
            &mut tx,
            EventoNuevo::nuevo(EVENTO, snapshot_id, pagina, &p)?,
        )
        .await?;
    }
    tx.confirmar().await?;
    Ok(total)
}

/// Reparte las listas y luego las promociones en grupos de hasta [`MAX_BYTES`].
fn agrupar(
    listas: Vec<ListaPrecios>,
    promociones: Vec<Promocion>,
) -> Result<Vec<Grupo>, serde_json::Error> {
    let mut grupos = vec![];
    let (mut grupo, mut bytes) = (Grupo::default(), 0_usize);
    let mut reservar = |grupo: &mut Grupo, n: usize| {
        if bytes > 0 && bytes.saturating_add(n) > MAX_BYTES {
            grupos.push(mem::take(grupo));
            bytes = 0;
        }
        bytes = bytes.saturating_add(n);
    };
    for l in listas {
        reservar(&mut grupo, serde_json::to_vec(&l)?.len());
        grupo.listas.push(l);
    }
    for p in promociones {
        reservar(&mut grupo, serde_json::to_vec(&p)?.len());
        grupo.promociones.push(p);
    }
    grupos.push(grupo);
    Ok(grupos)
}

/// Los siguientes ítems a `desde`, que avanza.
async fn leer_items(tx: &mut TxTenant, desde: &mut Uuid) -> Result<Vec<Precio>, sqlx::Error> {
    type Fila = (Uuid, Uuid, Uuid, Uuid, Option<Decimal>, bool, i32);
    let filas: Vec<Fila> = sqlx::query_as(
        "SELECT i.id, i.lista_id, i.producto_id, i.producto_unidad_id, i.valor, l.incluye_impuesto, i.version
           FROM items_lista i JOIN listas_precios l ON l.id = i.lista_id
          WHERE i.id > $1 ORDER BY i.id LIMIT $2",
    )
    .bind(*desde)
    .bind(MAX_ITEMS)
    .fetch_all(&mut **tx)
    .await?;
    if let Some(u) = filas.last() {
        *desde = u.0;
    }
    Ok(filas
        .into_iter()
        .map(
            |(_, lista_id, producto_id, producto_unidad_id, valor, incluye_impuesto, version)| {
                Precio {
                    lista_id,
                    producto_id,
                    producto_unidad_id,
                    valor: valor.map(texto),
                    incluye_impuesto,
                    version,
                }
            },
        )
        .collect())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    #[test]
    fn grupos() {
        let lista = |n: usize| ListaPrecios {
            id: Uuid::now_v7(),
            nombre: "L".into(),
            moneda: "PEN".into(),
            incluye_impuesto: false,
            derivar_por_factor: false,
            redondeo_derivado: "TRUNCAR_2".into(),
            vigente_desde: time::Date::MIN.replace_year(2026).unwrap(),
            vigente_hasta: None,
            establecimiento_ids: vec![Uuid::nil(); n],
            predeterminada: false,
            activo: true,
            version: 1,
        };
        let promocion = |n: usize| Promocion {
            id: Uuid::now_v7(),
            nombre: "P".into(),
            tipo: "PRODUCTO".into(),
            regla: serde_json::json!({"productoIds": vec![Uuid::nil(); n]}),
            beneficio: promociones::Beneficio {
                tipo: "PORCENTAJE".into(),
                valor: "5".into(),
            },
            vigente_desde: time::OffsetDateTime::UNIX_EPOCH,
            vigente_hasta: time::OffsetDateTime::UNIX_EPOCH,
            todos_establecimientos: true,
            establecimiento_ids: vec![],
            estado: promociones::Estado::Vencida,
            version: 1,
        };
        let tamanos = |g: Vec<Grupo>| -> Vec<(usize, usize)> {
            g.iter()
                .map(|g| (g.listas.len(), g.promociones.len()))
                .collect()
        };
        // Sin nada hay un grupo vacío: la página única del contrato.
        assert_eq!(agrupar(vec![], vec![]).unwrap(), vec![Grupo::default()]);
        // ~39 KB por cada mil establecimientos.
        let g = agrupar((0..20).map(|_| lista(1000)).collect(), vec![]).unwrap();
        assert_eq!(tamanos(g), [(13, 0), (7, 0)]);
        // Una lista enorme va sola, sin grupos vacíos antes.
        let g = agrupar(vec![lista(20_000), lista(1)], vec![]).unwrap();
        assert_eq!(tamanos(g), [(1, 0), (1, 0)]);
        // Las promociones llenan lo que dejan las listas.
        let l = (0..7).map(|_| lista(1000)).collect();
        let g = agrupar(l, (0..20).map(|_| promocion(1000)).collect()).unwrap();
        assert_eq!(tamanos(g), [(7, 6), (0, 13), (0, 1)]);
    }
}
