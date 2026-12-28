//! `r_productos`, `r_producto_unidades` y `r_referencias`.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::types::Json;
use sv_calculo::Isc;
use sv_plataforma::{
    ErrorCaja,
    datos::TxTenant,
    eventos::{ErrorManejador, Evento, Manejador},
};
use uuid::Uuid;

use super::desconocido;
use crate::proto::catalogo as proto;

const REGISTRADO: &str = "pe.sisventas.catalogo.ProductoRegistrado.v1";
const ACTUALIZADO: &str = "pe.sisventas.catalogo.ProductoActualizado.v1";
const DE_BAJA: &str = "pe.sisventas.catalogo.ProductoDadoDeBaja.v1";
const REFERENCIA: &str = "pe.sisventas.catalogo.ReferenciaCatalogoActualizada.v1";
const SNAPSHOT: &str = "pe.sisventas.catalogo.CatalogoSnapshot.v1";

/// Sin `UnidadVentaProductoActualizada`: siempre sale junto a un
/// `ProductoActualizado` de la misma versión, que ya trae las unidades.
pub(super) const TIPOS: [&str; 5] = [REGISTRADO, ACTUALIZADO, DE_BAJA, REFERENCIA, SNAPSHOT];

/// Producto con todas sus unidades: `data` de los eventos o respuesta del gRPC.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Producto {
    id: Uuid,
    codigo: String,
    nombre: String,
    categoria_id: Uuid,
    marca_id: Option<Uuid>,
    afectacion_igv: String,
    codigo_tasa: Option<String>,
    isc: Option<Isc>,
    icbper: bool,
    activo: bool,
    version: i32,
    unidades: Vec<Unidad>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Unidad {
    id: Uuid,
    nombre: String,
    abreviatura: String,
    factor: Decimal,
    es_base: bool,
    activo: bool,
}

impl TryFrom<proto::Producto> for Producto {
    type Error = ErrorCaja;

    fn try_from(p: proto::Producto) -> Result<Self, ErrorCaja> {
        let isc = match p.isc {
            None => None,
            Some(i) => {
                let valor = match i.valor.ok_or("isc sin valor")? {
                    proto::isc::Valor::Tasa(v) => {
                        json!({"sistema": i.sistema, "tasa": v, "precioSugerido": i.precio_sugerido})
                    }
                    proto::isc::Valor::Monto(v) => json!({"sistema": i.sistema, "monto": v}),
                };
                Some(serde_json::from_value(valor)?)
            }
        };
        Ok(Self {
            id: p.id.parse()?,
            codigo: p.codigo,
            nombre: p.nombre,
            categoria_id: p.categoria_id.parse()?,
            marca_id: p.marca_id.map(|m| m.parse()).transpose()?,
            afectacion_igv: p.afectacion_igv,
            codigo_tasa: p.codigo_tasa,
            isc,
            icbper: p.icbper,
            activo: p.activo,
            version: p.version,
            unidades: p
                .unidades
                .into_iter()
                .map(|u| {
                    Ok(Unidad {
                        id: u.id.parse()?,
                        nombre: u.nombre,
                        abreviatura: u.abreviatura,
                        factor: u.factor.parse()?,
                        es_base: u.es_base,
                        activo: u.activo,
                    })
                })
                .collect::<Result<_, ErrorCaja>>()?,
        })
    }
}

#[derive(Deserialize, Serialize)]
struct Referencia {
    tipo: String,
    id: Uuid,
    nombre: String,
    activo: bool,
    version: i32,
}

#[derive(Deserialize)]
struct Pagina {
    referencias: Vec<Referencia>,
    productos: Vec<Producto>,
}

/// Aplica los eventos de Catálogo.
#[derive(Clone, Copy, Debug)]
pub struct Catalogo;

impl Manejador for Catalogo {
    async fn manejar(&self, tx: &mut TxTenant, e: &Evento) -> Result<(), ErrorManejador> {
        match e.tipo.as_str() {
            REGISTRADO | ACTUALIZADO | DE_BAJA => guardar_productos(tx, vec![e.leer()?]).await,
            REFERENCIA => referencias(tx, vec![e.leer()?]).await,
            SNAPSHOT => {
                let p: Pagina = e.leer()?;
                referencias(tx, p.referencias).await?;
                guardar_productos(tx, p.productos).await
            }
            otro => Err(desconocido(otro)),
        }
    }
}

/// Guarda los productos que son más nuevos que los de la réplica.
///
/// # Errors
/// Un factor no positivo, o los de la base.
pub async fn guardar_productos(
    tx: &mut TxTenant,
    productos: Vec<Producto>,
) -> Result<(), ErrorManejador> {
    if let Some(p) = productos
        .iter()
        .find(|p| p.unidades.iter().any(|u| u.factor <= Decimal::ZERO))
    {
        return Err(ErrorManejador::Permanente(
            format!("producto {}: factor de unidad no positivo", p.id).into(),
        ));
    }
    let tenant = tx.tenant().uuid();
    let productos = Json(productos);
    let nuevos: Vec<Uuid> = sqlx::query_scalar(
        r#"INSERT INTO r_productos (tenant_id, id, codigo, nombre, categoria_id, marca_id, afectacion_igv,
                                    codigo_tasa, isc, icbper, activo, version)
           SELECT $1, p.id, p.codigo, p.nombre, p."categoriaId", p."marcaId", p."afectacionIgv",
                  p."codigoTasa", p.isc, p.icbper, p.activo, p.version
             FROM jsonb_to_recordset($2) AS p(id uuid, codigo text, nombre text, "categoriaId" uuid,
                  "marcaId" uuid, "afectacionIgv" text, "codigoTasa" text, isc jsonb, icbper boolean,
                  activo boolean, version integer)
            ORDER BY p.id
           ON CONFLICT (tenant_id, id) DO UPDATE
             SET codigo = EXCLUDED.codigo, nombre = EXCLUDED.nombre, categoria_id = EXCLUDED.categoria_id,
                 marca_id = EXCLUDED.marca_id, afectacion_igv = EXCLUDED.afectacion_igv,
                 codigo_tasa = EXCLUDED.codigo_tasa, isc = EXCLUDED.isc, icbper = EXCLUDED.icbper,
                 activo = EXCLUDED.activo, version = EXCLUDED.version
           WHERE r_productos.version < EXCLUDED.version
           RETURNING id"#,
    )
    .bind(tenant)
    .bind(&productos)
    .fetch_all(&mut **tx)
    .await?;
    if nuevos.is_empty() {
        return Ok(());
    }
    // El evento trae todas las unidades: se reemplazan juntas.
    sqlx::query("DELETE FROM r_producto_unidades WHERE producto_id = ANY($1)")
        .bind(&nuevos)
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        r#"INSERT INTO r_producto_unidades (tenant_id, id, producto_id, nombre, abreviatura, factor, es_base, activo)
           SELECT $1, u.id, p.id, u.nombre, u.abreviatura, u.factor, u."esBase", u.activo
             FROM jsonb_to_recordset($2) AS p(id uuid, unidades jsonb),
                  jsonb_to_recordset(p.unidades) AS u(id uuid, nombre text, abreviatura text, factor numeric,
                                                      "esBase" boolean, activo boolean)
            WHERE p.id = ANY($3)"#,
    )
    .bind(tenant)
    .bind(&productos)
    .bind(&nuevos)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Solo categorías y marcas: el resto no se usa en Precios.
async fn referencias(tx: &mut TxTenant, mut refs: Vec<Referencia>) -> Result<(), ErrorManejador> {
    refs.retain(|r| matches!(r.tipo.as_str(), "CATEGORIA" | "MARCA"));
    sqlx::query(
        "INSERT INTO r_referencias (tenant_id, id, tipo, nombre, activo, version)
         SELECT $1, r.id, r.tipo, r.nombre, r.activo, r.version
           FROM jsonb_to_recordset($2) AS r(id uuid, tipo text, nombre text, activo boolean, version integer)
          ORDER BY r.id
         ON CONFLICT (tenant_id, id) DO UPDATE
           SET tipo = EXCLUDED.tipo, nombre = EXCLUDED.nombre, activo = EXCLUDED.activo, version = EXCLUDED.version
         WHERE r_referencias.version < EXCLUDED.version",
    )
    .bind(tx.tenant().uuid())
    .bind(Json(refs))
    .execute(&mut **tx)
    .await?;
    Ok(())
}
