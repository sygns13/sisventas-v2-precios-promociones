//! Qué precio rige para una unidad (H-PRE-01).

use std::collections::HashMap;

use rust_decimal::Decimal;
use sv_calculo::{PrecioDerivado, PrecioLista, RedondeoDerivado};
use sv_plataforma::datos::TxTenant;
use time::Date;
use uuid::Uuid;

/// Dónde y cuándo se busca el precio.
#[derive(Clone, Copy, Debug)]
pub struct Consulta {
    /// `None` = solo la lista predeterminada, o la pedida si es para todos.
    pub establecimiento: Option<Uuid>,
    /// Fecha de negocio.
    pub fecha: Date,
    /// Lista pedida: se usa solo esa, sin recurrir a la predeterminada.
    pub lista: Option<Uuid>,
}

#[derive(sqlx::FromRow)]
struct Fila {
    unidad: Uuid,
    lista_id: Uuid,
    version: i32,
    incluye_impuesto: bool,
    redondeo_derivado: String,
    valor: Option<Decimal>,
    valor_base: Option<Decimal>,
}

/// Precio de cada unidad, con una sola consulta. Una unidad que falta en el
/// resultado no tiene precio.
///
/// Orden: propio en la lista del establecimiento, propio en la predeterminada,
/// derivado en la del establecimiento y derivado en la predeterminada. Solo
/// cuentan las listas activas y vigentes.
///
/// # Errors
/// Los de la base de datos.
pub async fn resolver(
    tx: &mut TxTenant,
    c: Consulta,
    unidades: &[Uuid],
) -> Result<HashMap<Uuid, PrecioLista>, sqlx::Error> {
    let filas: Vec<Fila> = sqlx::query_as(
        "WITH listas AS (
           SELECT l.* FROM listas_precios l
            WHERE l.activo AND l.vigente_desde <= $2 AND (l.vigente_hasta IS NULL OR l.vigente_hasta >= $2)
              AND CASE WHEN $4::uuid IS NULL
                    THEN l.predeterminada
                      OR EXISTS (SELECT 1 FROM lista_establecimientos e
                                  WHERE e.lista_id = l.id AND e.establecimiento_id = $3)
                    ELSE l.id = $4
                     AND (NOT EXISTS (SELECT 1 FROM lista_establecimientos e WHERE e.lista_id = l.id)
                      OR EXISTS (SELECT 1 FROM lista_establecimientos e
                                  WHERE e.lista_id = l.id AND e.establecimiento_id = $3))
                  END)
         SELECT DISTINCT ON (u.id) u.id AS unidad, l.id AS lista_id, l.version, l.incluye_impuesto,
                l.redondeo_derivado, propio.valor, base.valor AS valor_base
           FROM r_producto_unidades u
          CROSS JOIN listas l
           LEFT JOIN items_lista propio ON propio.lista_id = l.id AND propio.producto_unidad_id = u.id
           LEFT JOIN r_producto_unidades b ON l.derivar_por_factor AND b.producto_id = u.producto_id AND b.es_base
           LEFT JOIN items_lista base ON base.lista_id = l.id AND base.producto_unidad_id = b.id
          WHERE u.id = ANY($1) AND (propio.valor IS NOT NULL OR base.valor IS NOT NULL)
          ORDER BY u.id, propio.valor IS NULL, l.predeterminada, l.id",
    )
    .bind(unidades)
    .bind(c.fecha)
    .bind(c.establecimiento)
    .bind(c.lista)
    .fetch_all(&mut **tx)
    .await?;
    Ok(filas
        .into_iter()
        .map(|f| {
            let redondeo = match f.redondeo_derivado.as_str() {
                "HALF_UP_2" => RedondeoDerivado::HalfUp2,
                _ => RedondeoDerivado::Truncar2,
            };
            let p = PrecioLista {
                lista_id: f.lista_id.to_string(),
                lista_version: f.version,
                incluye_impuesto: f.incluye_impuesto,
                valor: f.valor,
                derivado: f.valor_base.map(|valor_base| PrecioDerivado {
                    valor_base,
                    redondeo,
                }),
            };
            (f.unidad, p)
        })
        .collect())
}
