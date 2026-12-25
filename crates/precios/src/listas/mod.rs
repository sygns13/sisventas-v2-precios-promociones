//! Listas de precios e ítems (H-PRE-01).
//!
//! Los cambios de cabecera de una empresa van uno tras otro (candado por
//! empresa): así se cumplen PRE-R1 y que un establecimiento tenga a lo sumo una
//! lista asignada por fecha.

mod csv;
mod items;
mod lecturas;
mod resolucion;
mod snapshots;

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sv_plataforma::{
    datos::TxTenant,
    eventos::{EventoNuevo, encolar},
    tenant::TenantId,
};
use time::{Date, OffsetDateTime, UtcOffset};
use uuid::Uuid;

pub use csv::exportar;
pub use items::{ItemDatos, ItemLista, ItemsDatos, guardar_items, quitar_item};
pub(crate) use items::{decimal, texto};
pub use lecturas::{Filtro, ItemLeido, PaginaItems, items, listar, por_ids};
pub use resolucion::{Consulta, PrecioConDatos, lista_sin_precio, resolver, resolver_con_datos};
pub use snapshots::{ErrorSnapshots, solicitar_snapshots};

use crate::error::{Campos, Error};

const EVENTO_LISTA: &str = "pe.sisventas.precios.ListaPreciosActualizada.v1";
const MAX_NOMBRE: usize = 150;

/// Quién hace el cambio y en qué empresa.
#[derive(Clone, Debug)]
pub struct Autor {
    /// Empresa del token.
    pub tenant: TenantId,
    /// `sub` del token.
    pub sub: String,
}

/// Cabecera de una lista. Misma forma en REST, `ListaPreciosActualizada` y
/// `PreciosSnapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
#[allow(missing_docs)]
pub struct ListaPrecios {
    pub id: Uuid,
    pub nombre: String,
    pub moneda: String,
    pub incluye_impuesto: bool,
    pub derivar_por_factor: bool,
    pub redondeo_derivado: String,
    pub vigente_desde: Date,
    /// Inclusive; `None` = sin fin.
    pub vigente_hasta: Option<Date>,
    /// Vacío = disponible para todos.
    pub establecimiento_ids: Vec<Uuid>,
    pub predeterminada: bool,
    pub activo: bool,
    pub version: i32,
}

/// Datos editables de una lista (`ListaDatos` del contrato).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[allow(missing_docs)]
pub struct ListaDatos {
    pub nombre: String,
    #[serde(default = "pen")]
    pub moneda: String,
    #[serde(default)]
    pub incluye_impuesto: bool,
    #[serde(default)]
    pub derivar_por_factor: bool,
    #[serde(default = "truncar")]
    pub redondeo_derivado: String,
    pub vigente_desde: Date,
    #[serde(default)]
    pub vigente_hasta: Option<Date>,
    #[serde(default)]
    pub establecimiento_ids: Vec<Uuid>,
}

fn pen() -> String {
    "PEN".into()
}

fn truncar() -> String {
    "TRUNCAR_2".into()
}

/// Hora de Lima: UTC-5, sin horario de verano (ADR-012).
pub(crate) fn lima() -> UtcOffset {
    UtcOffset::from_hms(-5, 0, 0).unwrap_or(UtcOffset::UTC)
}

/// Fecha de negocio (ADR-012).
#[must_use]
pub fn hoy() -> Date {
    OffsetDateTime::now_utc().to_offset(lima()).date()
}

macro_rules! select_lista {
    ($resto:literal) => {
        concat!(
            "SELECT l.id, l.nombre, l.moneda, l.incluye_impuesto, l.derivar_por_factor, l.redondeo_derivado,
                    l.vigente_desde, l.vigente_hasta, l.predeterminada, l.activo, l.version,
                    ARRAY(SELECT e.establecimiento_id FROM lista_establecimientos e
                           WHERE e.lista_id = l.id ORDER BY 1) AS establecimiento_ids
               FROM listas_precios l ",
            $resto
        )
    };
}
use select_lista;

/// Crea una lista activa. La primera de la empresa es la predeterminada (PRE-R1).
///
/// # Errors
/// [`Error::Validacion`] o los de la base.
pub async fn crear(pool: &PgPool, a: &Autor, mut d: ListaDatos) -> Result<ListaPrecios, Error> {
    let mut tx = cambiar(pool, a).await?;
    let primera: bool =
        sqlx::query_scalar("SELECT NOT EXISTS (SELECT 1 FROM listas_precios WHERE predeterminada)")
            .fetch_one(&mut *tx)
            .await?;
    let id = Uuid::now_v7();
    let mut c = Campos::default();
    validar(&mut tx, id, &mut d, &[], &mut c).await?;
    if primera {
        validar_predeterminada(d.vigente_hasta, &d.establecimiento_ids, &mut c);
    }
    validar_solape(&mut tx, id, &d, &mut c).await?;
    c.terminar()?;
    sqlx::query(
        "INSERT INTO listas_precios (id, tenant_id, nombre, moneda, incluye_impuesto, derivar_por_factor,
                redondeo_derivado, vigente_desde, vigente_hasta, predeterminada, creado_por, actualizado_por)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)",
    )
    .bind(id)
    .bind(a.tenant.uuid())
    .bind(&d.nombre)
    .bind(&d.moneda)
    .bind(d.incluye_impuesto)
    .bind(d.derivar_por_factor)
    .bind(&d.redondeo_derivado)
    .bind(d.vigente_desde)
    .bind(d.vigente_hasta)
    .bind(primera)
    .bind(&a.sub)
    .execute(&mut *tx)
    .await?;
    asignar(&mut tx, id, &d.establecimiento_ids).await?;
    terminar(tx, id).await
}

/// Reemplaza la cabecera, sin tocar los ítems.
///
/// # Errors
/// [`Error::NoEncontrado`], [`Error::Version`], [`Error::Validacion`] o los de la base.
pub async fn modificar(
    pool: &PgPool,
    a: &Autor,
    id: Uuid,
    version: i32,
    mut d: ListaDatos,
) -> Result<ListaPrecios, Error> {
    let mut tx = cambiar(pool, a).await?;
    let previa = bloquear(&mut tx, id).await?;
    if previa.version != version {
        return Err(Error::Version);
    }
    let mut c = Campos::default();
    validar(&mut tx, id, &mut d, &previa.establecimiento_ids, &mut c).await?;
    if d.incluye_impuesto != previa.incluye_impuesto && con_precios(&mut tx, id).await? {
        // Los valores pasarían a significar otra cosa.
        c.agregar(
            "incluyeImpuesto",
            "No se puede cambiar: la lista ya tiene precios.",
        );
    }
    if previa.predeterminada {
        validar_predeterminada(d.vigente_hasta, &d.establecimiento_ids, &mut c);
        if d.vigente_desde > previa.vigente_desde && d.vigente_desde > hoy() {
            c.agregar(
                "vigenteDesde",
                "La lista predeterminada ya rige: no puede pasar a una fecha futura.",
            );
        }
    }
    if previa.activo {
        validar_solape(&mut tx, id, &d, &mut c).await?;
    }
    c.terminar()?;
    sqlx::query(
        "UPDATE listas_precios
            SET nombre = $2, moneda = $3, incluye_impuesto = $4, derivar_por_factor = $5, redondeo_derivado = $6,
                vigente_desde = $7, vigente_hasta = $8, version = version + 1, actualizado_en = now(),
                actualizado_por = $9
          WHERE id = $1",
    )
    .bind(id)
    .bind(&d.nombre)
    .bind(&d.moneda)
    .bind(d.incluye_impuesto)
    .bind(d.derivar_por_factor)
    .bind(&d.redondeo_derivado)
    .bind(d.vigente_desde)
    .bind(d.vigente_hasta)
    .bind(&a.sub)
    .execute(&mut *tx)
    .await?;
    asignar(&mut tx, id, &d.establecimiento_ids).await?;
    terminar(tx, id).await
}

/// Hace predeterminada la lista; la anterior deja de serlo (PRE-R1). Repetirlo
/// no cambia nada.
///
/// # Errors
/// [`Error::NoEncontrado`], [`Error::Validacion`] o los de la base.
pub async fn predeterminar(pool: &PgPool, a: &Autor, id: Uuid) -> Result<(), Error> {
    let mut tx = cambiar(pool, a).await?;
    let l = bloquear(&mut tx, id).await?;
    if l.predeterminada {
        return Ok(());
    }
    let mut c = Campos::default();
    if !l.activo {
        c.agregar("activo", "La lista está inactiva.");
    }
    if l.vigente_desde > hoy() {
        c.agregar("vigenteDesde", "La lista aún no rige.");
    }
    validar_predeterminada(l.vigente_hasta, &l.establecimiento_ids, &mut c);
    c.terminar()?;
    // Primero la anterior: el índice único no admite dos a la vez.
    let anterior: Option<Uuid> = sqlx::query_scalar(
        "UPDATE listas_precios SET predeterminada = false, version = version + 1, actualizado_en = now(),
                actualizado_por = $1
          WHERE predeterminada RETURNING id",
    )
    .bind(&a.sub)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(anterior) = anterior {
        publicar(&mut tx, anterior).await?;
    }
    sqlx::query(
        "UPDATE listas_precios SET predeterminada = true, version = version + 1, actualizado_en = now(),
                actualizado_por = $2
          WHERE id = $1",
    )
    .bind(id)
    .bind(&a.sub)
    .execute(&mut *tx)
    .await?;
    terminar(tx, id).await?;
    Ok(())
}

/// Activa o desactiva la lista. Repetirlo no cambia nada.
///
/// # Errors
/// [`Error::NoEncontrado`], [`Error::Validacion`] o los de la base.
pub async fn cambiar_estado(pool: &PgPool, a: &Autor, id: Uuid, activo: bool) -> Result<(), Error> {
    let mut tx = cambiar(pool, a).await?;
    let l = bloquear(&mut tx, id).await?;
    if l.activo == activo {
        return Ok(());
    }
    if l.predeterminada {
        return Err(Error::campo(
            "activo",
            "Es la lista predeterminada: elija otra antes de desactivarla.",
        ));
    }
    if activo {
        let mut c = Campos::default();
        let vigencia = (l.vigente_desde, l.vigente_hasta);
        solape(&mut tx, id, vigencia, &l.establecimiento_ids, &mut c).await?;
        c.terminar()?;
    }
    sqlx::query(
        "UPDATE listas_precios SET activo = $2, version = version + 1, actualizado_en = now(),
                actualizado_por = $3
          WHERE id = $1",
    )
    .bind(id)
    .bind(activo)
    .bind(&a.sub)
    .execute(&mut *tx)
    .await?;
    terminar(tx, id).await?;
    Ok(())
}

/// Abre la transacción de un cambio de cabecera, con el candado de la empresa.
async fn cambiar(pool: &PgPool, a: &Autor) -> Result<TxTenant, Error> {
    let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('precios.listas:' || $1, 0))")
        .bind(a.tenant.to_string())
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn leer(tx: &mut TxTenant, id: Uuid) -> Result<ListaPrecios, Error> {
    sqlx::query_as(select_lista!("WHERE l.id = $1"))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NoEncontrado)
}

/// Lee la lista e impide que otro cambie sus ítems hasta el final.
async fn bloquear(tx: &mut TxTenant, id: Uuid) -> Result<ListaPrecios, Error> {
    sqlx::query_as(select_lista!("WHERE l.id = $1 FOR UPDATE OF l"))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NoEncontrado)
}

/// Publica la lista y confirma. Devuelve cómo quedó.
async fn terminar(mut tx: TxTenant, id: Uuid) -> Result<ListaPrecios, Error> {
    let l = publicar(&mut tx, id).await?;
    tx.confirmar().await?;
    Ok(l)
}

async fn publicar(tx: &mut TxTenant, id: Uuid) -> Result<ListaPrecios, Error> {
    let l = leer(tx, id).await?;
    let e = EventoNuevo::nuevo(EVENTO_LISTA, id, l.version.into(), &l)?;
    encolar(tx, e).await?;
    Ok(l)
}

async fn asignar(tx: &mut TxTenant, id: Uuid, establecimientos: &[Uuid]) -> Result<(), Error> {
    sqlx::query("DELETE FROM lista_establecimientos WHERE lista_id = $1")
        .bind(id)
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        "INSERT INTO lista_establecimientos (tenant_id, lista_id, establecimiento_id)
         SELECT $1, $2, e FROM unnest($3::uuid[]) AS e",
    )
    .bind(tx.tenant().uuid())
    .bind(id)
    .bind(establecimientos)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn con_precios(tx: &mut TxTenant, id: Uuid) -> Result<bool, Error> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM items_lista WHERE lista_id = $1 AND valor IS NOT NULL)",
    )
    .bind(id)
    .fetch_one(&mut **tx)
    .await?)
}

/// Reglas comunes al alta y a la modificación.
async fn validar(
    tx: &mut TxTenant,
    id: Uuid,
    d: &mut ListaDatos,
    previos: &[Uuid],
    c: &mut Campos,
) -> Result<(), Error> {
    if validar_nombre(&mut d.nombre, c) {
        let repetido: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM listas_precios WHERE lower(nombre) = lower($1) AND id <> $2)",
        )
        .bind(&d.nombre)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
        if repetido {
            c.agregar("nombre", "Ya existe una lista con ese nombre.");
        }
    }
    if d.moneda != "PEN" {
        c.agregar("moneda", "Solo se admite PEN.");
    }
    if !matches!(d.redondeo_derivado.as_str(), "TRUNCAR_2" | "HALF_UP_2") {
        c.agregar("redondeoDerivado", "Debe ser TRUNCAR_2 o HALF_UP_2.");
    }
    if d.vigente_hasta.is_some_and(|h| h < d.vigente_desde) {
        c.agregar("vigenteHasta", "Es anterior a vigenteDesde.");
    }
    validar_establecimientos(tx, &mut d.establecimiento_ids, previos, c).await
}

/// Quita los espacios de los extremos y revisa el nombre. Devuelve si es válido.
pub(crate) fn validar_nombre(nombre: &mut String, c: &mut Campos) -> bool {
    *nombre = nombre.trim().to_owned();
    if nombre.is_empty() {
        c.agregar("nombre", "Es obligatorio.");
    } else if nombre.chars().count() > MAX_NOMBRE {
        c.agregar("nombre", format!("Hasta {MAX_NOMBRE} caracteres."));
    } else if nombre.contains(char::is_control) {
        c.agregar("nombre", "Tiene caracteres no permitidos.");
    } else {
        return true;
    }
    false
}

/// Ordena los establecimientos y revisa que los nuevos existan y estén activos.
/// Los `previos` se conservan aunque ya no lo estén (R461).
pub(crate) async fn validar_establecimientos(
    tx: &mut TxTenant,
    ids: &mut Vec<Uuid>,
    previos: &[Uuid],
    c: &mut Campos,
) -> Result<(), Error> {
    let total = ids.len();
    ids.sort_unstable();
    ids.dedup();
    if ids.len() < total {
        c.agregar("establecimientoIds", "Hay establecimientos repetidos.");
    }
    let nuevos: Vec<Uuid> = ids
        .iter()
        .filter(|e| !previos.contains(e))
        .copied()
        .collect();
    let invalidos: Vec<Uuid> = sqlx::query_scalar(
        "SELECT e FROM unnest($1::uuid[]) AS e
          WHERE NOT EXISTS (SELECT 1 FROM r_establecimientos r WHERE r.id = e AND r.activo)",
    )
    .bind(&nuevos)
    .fetch_all(&mut **tx)
    .await?;
    for e in invalidos {
        c.agregar(
            "establecimientoIds",
            format!("{e}: no existe o está inactivo."),
        );
    }
    Ok(())
}

/// La predeterminada rige en todos los establecimientos y no vence: si no,
/// alguno se quedaría sin precios.
fn validar_predeterminada(hasta: Option<Date>, establecimientos: &[Uuid], c: &mut Campos) {
    if hasta.is_some() {
        c.agregar("vigenteHasta", "La lista predeterminada no puede vencer.");
    }
    if !establecimientos.is_empty() {
        c.agregar(
            "establecimientoIds",
            "La lista predeterminada es para todos los establecimientos.",
        );
    }
}

async fn validar_solape(
    tx: &mut TxTenant,
    id: Uuid,
    d: &ListaDatos,
    c: &mut Campos,
) -> Result<(), Error> {
    let vigencia = (d.vigente_desde, d.vigente_hasta);
    solape(tx, id, vigencia, &d.establecimiento_ids, c).await
}

/// Un establecimiento tiene a lo sumo una lista activa asignada en cada fecha.
async fn solape(
    tx: &mut TxTenant,
    id: Uuid,
    (desde, hasta): (Date, Option<Date>),
    establecimientos: &[Uuid],
    c: &mut Campos,
) -> Result<(), Error> {
    let otras: Vec<(String, String)> = sqlx::query_as(
        "SELECT coalesce(r.nombre, e.establecimiento_id::text), l.nombre
           FROM lista_establecimientos e
           JOIN listas_precios l ON l.id = e.lista_id
           LEFT JOIN r_establecimientos r ON r.id = e.establecimiento_id
          WHERE e.establecimiento_id = ANY($1) AND l.id <> $2 AND l.activo
            AND ($4::date IS NULL OR l.vigente_desde <= $4)
            AND (l.vigente_hasta IS NULL OR l.vigente_hasta >= $3)
          ORDER BY 1, 2",
    )
    .bind(establecimientos)
    .bind(id)
    .bind(desde)
    .bind(hasta)
    .fetch_all(&mut **tx)
    .await?;
    for (establecimiento, lista) in otras {
        c.agregar(
            "establecimientoIds",
            format!("{establecimiento} ya tiene la lista «{lista}» en esas fechas."),
        );
    }
    Ok(())
}
