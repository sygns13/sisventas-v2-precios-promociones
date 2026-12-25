//! Consultas de listas e ítems para el subgrafo (H-PRE-06).

use rust_decimal::Decimal;
use sqlx::PgPool;
use sv_calculo::PrecioLista;
use sv_plataforma::{datos::TxTenant, tenant::TenantId};
use uuid::Uuid;

use super::{ListaPrecios, PrecioConDatos, leer, select_lista};
use crate::{cotizacion::Fiscal, error::Error};

/// Listas de la empresa: primero la predeterminada, luego por nombre.
/// `activo` sin valor = todas.
///
/// # Errors
/// Los de la base.
pub async fn listar(
    pool: &PgPool,
    tenant: TenantId,
    activo: Option<bool>,
) -> Result<Vec<ListaPrecios>, sqlx::Error> {
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    sqlx::query_as(select_lista!(
        "WHERE $1::boolean IS NULL OR l.activo = $1 ORDER BY NOT l.predeterminada, lower(l.nombre)"
    ))
    .bind(activo)
    .fetch_all(&mut *tx)
    .await
}

/// Las listas pedidas que existen.
///
/// # Errors
/// Los de la base.
pub async fn por_ids(
    pool: &PgPool,
    tenant: TenantId,
    ids: &[Uuid],
) -> Result<Vec<ListaPrecios>, sqlx::Error> {
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    sqlx::query_as(select_lista!("WHERE l.id = ANY($1)"))
        .bind(ids)
        .fetch_all(&mut *tx)
        .await
}

/// Qué ítems de una lista se piden.
#[derive(Clone, Debug, Default)]
pub struct Filtro {
    /// Palabras que deben estar en el código o en el nombre del producto.
    pub buscar: String,
    /// Categoría del producto.
    pub categoria: Option<Uuid>,
    /// Desde 0.
    pub pagina: u32,
    /// Ítems por página.
    pub tamano: u32,
}

/// Precio propio de una unidad.
#[derive(Clone, Debug)]
#[allow(missing_docs)]
pub struct ItemLeido {
    pub id: Uuid,
    pub producto: Uuid,
    pub unidad: Uuid,
    /// En la base de la lista.
    pub valor: Decimal,
    pub version: i32,
    /// Para calcular los precios unitarios.
    pub precio: PrecioConDatos,
}

/// Página de ítems y cuántos hay en total.
#[derive(Clone, Debug)]
#[allow(missing_docs)]
pub struct PaginaItems {
    pub items: Vec<ItemLeido>,
    pub total: i64,
}

#[derive(sqlx::FromRow)]
struct Fila {
    id: Uuid,
    producto_id: Uuid,
    producto_unidad_id: Uuid,
    valor: Decimal,
    version: i32,
    #[sqlx(flatten)]
    fiscal: Fiscal,
}

macro_rules! de_items {
    ($columnas:literal, $resto:literal) => {
        concat!(
            "SELECT ",
            $columnas,
            " FROM items_lista i
              JOIN r_productos p ON p.id = i.producto_id
              JOIN r_producto_unidades u ON u.id = i.producto_unidad_id
             WHERE i.lista_id = $1 AND i.valor IS NOT NULL AND ($2::uuid IS NULL OR p.categoria_id = $2)
               AND normalizar_busqueda(p.codigo || ' ' || p.nombre) LIKE ALL (
                     SELECT '%' || regexp_replace(normalizar_busqueda(w), '([\\\\%_])', '\\\\\\1', 'g') || '%'
                       FROM unnest($3::text[]) AS w) ",
            $resto
        )
    };
}

/// Precios propios de una lista, por código de producto y factor. Sirve también
/// para una lista que no rige.
///
/// # Errors
/// [`Error::NoEncontrado`] o los de la base.
pub async fn items(
    pool: &PgPool,
    tenant: TenantId,
    lista: Uuid,
    f: &Filtro,
) -> Result<PaginaItems, Error> {
    let palabras: Vec<&str> = f.buscar.split_whitespace().collect();
    // Las dos consultas ven el mismo estado.
    let mut tx = TxTenant::iniciar_instantanea(pool, tenant).await?;
    let l = leer(&mut tx, lista).await?;
    let total: i64 = sqlx::query_scalar(de_items!("count(*)", ""))
        .bind(lista)
        .bind(f.categoria)
        .bind(&palabras)
        .fetch_one(&mut *tx)
        .await?;
    let filas: Vec<Fila> = sqlx::query_as(de_items!(
        "i.id, i.producto_id, i.producto_unidad_id, i.valor, i.version, u.factor, p.afectacion_igv, p.codigo_tasa,
         p.isc",
        "ORDER BY p.codigo, u.factor, i.id LIMIT $4 OFFSET $5"
    ))
    .bind(lista)
    .bind(f.categoria)
    .bind(&palabras)
    .bind(i64::from(f.tamano))
    .bind(i64::from(f.pagina).saturating_mul(f.tamano.into()))
    .fetch_all(&mut *tx)
    .await?;
    let items = filas
        .into_iter()
        .map(|f| ItemLeido {
            id: f.id,
            producto: f.producto_id,
            unidad: f.producto_unidad_id,
            valor: f.valor,
            version: f.version,
            precio: PrecioConDatos {
                precio: PrecioLista {
                    lista_id: l.id.to_string(),
                    lista_version: l.version,
                    incluye_impuesto: l.incluye_impuesto,
                    valor: Some(f.valor),
                    derivado: None,
                },
                fiscal: f.fiscal,
            },
        })
        .collect();
    Ok(PaginaItems { items, total })
}
