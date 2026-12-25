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

/// Listas que cuentan para la consulta (`$1` fecha, `$2` establecimiento, `$3`
/// lista pedida): activas, vigentes y, si se pide una, disponible ahí.
macro_rules! con_listas {
    ($resto:literal) => {
        concat!(
            "WITH listas AS (
               SELECT l.* FROM listas_precios l
                WHERE l.activo AND l.vigente_desde <= $1 AND (l.vigente_hasta IS NULL OR l.vigente_hasta >= $1)
                  AND CASE WHEN $3::uuid IS NULL
                        THEN l.predeterminada
                          OR EXISTS (SELECT 1 FROM lista_establecimientos e
                                      WHERE e.lista_id = l.id AND e.establecimiento_id = $2)
                        ELSE l.id = $3
                         AND (NOT EXISTS (SELECT 1 FROM lista_establecimientos e WHERE e.lista_id = l.id)
                          OR EXISTS (SELECT 1 FROM lista_establecimientos e
                                      WHERE e.lista_id = l.id AND e.establecimiento_id = $2))
                      END) ",
            $resto
        )
    };
}

/// Precio de cada unidad, con una sola consulta. Una unidad que falta en el
/// resultado no tiene precio.
///
/// Orden: propio en la lista del establecimiento, propio en la predeterminada,
/// derivado en la del establecimiento y derivado en la predeterminada. Solo
/// cuentan las listas activas y vigentes.
///
/// `LATERAL … LIMIT 1`: cada búsqueda va por el índice aunque las estadísticas
/// sean viejas. Con uniones simples, tras la carga masiva de una empresa
/// PostgreSQL recorría todas sus unidades por cada línea.
///
/// # Errors
/// Los de la base de datos.
pub async fn resolver(
    tx: &mut TxTenant,
    c: Consulta,
    unidades: &[Uuid],
) -> Result<HashMap<Uuid, PrecioLista>, sqlx::Error> {
    let filas: Vec<Fila> = sqlx::query_as(
        con_listas!("SELECT DISTINCT ON (u.id) u.id AS unidad, l.id AS lista_id, l.version, l.incluye_impuesto,
                l.redondeo_derivado, propio.valor, base.valor AS valor_base
           FROM r_producto_unidades u
          CROSS JOIN listas l
           LEFT JOIN LATERAL (SELECT i.valor FROM items_lista i
                               WHERE i.lista_id = l.id AND i.producto_unidad_id = u.id LIMIT 1) propio ON true
           LEFT JOIN LATERAL (SELECT b.id FROM r_producto_unidades b
                               WHERE l.derivar_por_factor AND b.producto_id = u.producto_id AND b.es_base LIMIT 1) b ON true
           LEFT JOIN LATERAL (SELECT i.valor FROM items_lista i
                               WHERE i.lista_id = l.id AND i.producto_unidad_id = b.id LIMIT 1) base ON true
          WHERE u.id = ANY($4) AND (propio.valor IS NOT NULL OR base.valor IS NOT NULL)
          ORDER BY u.id, propio.valor IS NULL, l.predeterminada, l.id"),
    )
    .bind(c.fecha)
    .bind(c.establecimiento)
    .bind(c.lista)
    .bind(unidades)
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

/// Lista que daría el precio de una unidad que no tiene ninguno: la pedida, la
/// del establecimiento o la predeterminada. Con precio manual, fija su base y
/// queda como constancia (R480).
///
/// # Errors
/// Los de la base de datos.
pub async fn lista_sin_precio(
    tx: &mut TxTenant,
    c: Consulta,
) -> Result<Option<PrecioLista>, sqlx::Error> {
    let fila: Option<(Uuid, i32, bool)> = sqlx::query_as(con_listas!(
        "SELECT id, version, incluye_impuesto FROM listas ORDER BY predeterminada, id LIMIT 1"
    ))
    .bind(c.fecha)
    .bind(c.establecimiento)
    .bind(c.lista)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(
        fila.map(|(id, lista_version, incluye_impuesto)| PrecioLista {
            lista_id: id.to_string(),
            lista_version,
            incluye_impuesto,
            valor: None,
            derivado: None,
        }),
    )
}
