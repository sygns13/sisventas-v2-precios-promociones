//! Ítems de una lista: precio propio de cada unidad de venta (PRE-R2).

use std::collections::{BTreeSet, HashSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sv_plataforma::{
    datos::TxTenant,
    eventos::{EventoNuevo, encolar_lote},
};
use uuid::Uuid;

use super::Autor;
use crate::{
    error::{Campos, Error},
    remotos::Remotos,
    replicas,
};

const EVENTO_PRECIO: &str = "pe.sisventas.precios.PrecioActualizado.v1";
/// Ítems por lote (contrato).
const MAX_ITEMS: usize = 1000;

/// Lote de `PUT /listas/{id}/items`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemsDatos {
    /// De 1 a 1000, sin repetir la unidad.
    pub items: Vec<ItemDatos>,
}

/// Precio de una unidad.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[allow(missing_docs)]
pub struct ItemDatos {
    pub producto_id: Uuid,
    pub producto_unidad_id: Uuid,
    /// Decimal ≥ 0 en la base de la lista.
    pub valor: String,
}

/// Ítem guardado.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[allow(missing_docs)]
pub struct ItemLista {
    pub id: Uuid,
    pub producto_id: Uuid,
    pub producto_unidad_id: Uuid,
    pub valor: String,
    pub version: i32,
}

/// `data` de `PrecioActualizado` e ítem de `PreciosSnapshot`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Precio {
    pub(super) lista_id: Uuid,
    pub(super) producto_id: Uuid,
    pub(super) producto_unidad_id: Uuid,
    /// `None` = quitado.
    pub(super) valor: Option<String>,
    pub(super) incluye_impuesto: bool,
    pub(super) version: i32,
}

type Fila = (Uuid, Uuid, Uuid, Decimal, i32);

/// Decimal como string, sin ceros a la derecha (ADR-013).
pub(crate) fn texto(d: Decimal) -> String {
    d.normalize().to_string()
}

/// Decimal del contrato: `^(0|[1-9][0-9]{0,11})(\.[0-9]{1,6})?$`.
pub(crate) fn decimal(s: &str) -> Option<Decimal> {
    let (entero, fraccion) = match s.split_once('.') {
        Some((e, f)) => (e, Some(f)),
        None => (s, None),
    };
    let digitos =
        |s: &str, max| (1..=max).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit());
    let valido = digitos(entero, 12)
        && (entero == "0" || !entero.starts_with('0'))
        && fraccion.is_none_or(|f| digitos(f, 6));
    if valido { s.parse().ok() } else { None }
}

/// Crea o reemplaza el precio de cada unidad; todo o nada. Los productos que
/// aún no llegaron por eventos se piden a Catálogo. Devuelve los ítems en el
/// orden del lote; solo cambian de versión los que tienen otro valor.
///
/// # Errors
/// [`Error::NoEncontrado`], [`Error::Validacion`], [`Error::Catalogo`] o los de la base.
pub async fn guardar_items(
    pool: &PgPool,
    catalogo: &Remotos,
    a: &Autor,
    lista: Uuid,
    d: ItemsDatos,
) -> Result<Vec<ItemLista>, Error> {
    let valores = validar_lote(&d.items)?;
    let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
    let mut incluye_impuesto = compartir(&mut tx, lista).await?;
    let faltan = faltantes(&mut tx, &d.items).await?;
    if !faltan.is_empty() {
        // Sin transacción abierta durante la llamada.
        tx.revertir().await?;
        let productos = catalogo
            .productos(a.tenant, &faltan)
            .await
            .map_err(Error::Catalogo)?;
        tx = TxTenant::iniciar(pool, a.tenant).await?;
        replicas::guardar_productos(&mut tx, productos).await?;
        incluye_impuesto = compartir(&mut tx, lista).await?;
    }
    validar_unidades(&mut tx, &d.items).await?;

    let productos: Vec<Uuid> = d.items.iter().map(|i| i.producto_id).collect();
    let unidades: Vec<Uuid> = d.items.iter().map(|i| i.producto_unidad_id).collect();
    let ids: Vec<Uuid> = d.items.iter().map(|_| Uuid::now_v7()).collect();
    // En orden de unidad: dos lotes simultáneos no se bloquean entre sí.
    let cambiados: Vec<Fila> = sqlx::query_as(
        "INSERT INTO items_lista AS i (id, tenant_id, lista_id, producto_id, producto_unidad_id, valor, actualizado_por)
         SELECT e.id, $1, $2, e.producto, e.unidad, e.valor, $7
           FROM unnest($3::uuid[], $4::uuid[], $5::uuid[], $6::numeric[]) AS e (id, producto, unidad, valor)
          ORDER BY e.unidad
         ON CONFLICT (lista_id, producto_unidad_id) DO UPDATE
           SET valor = EXCLUDED.valor, version = i.version + 1, actualizado_en = now(),
               actualizado_por = EXCLUDED.actualizado_por
         WHERE i.valor IS DISTINCT FROM EXCLUDED.valor
         RETURNING id, producto_id, producto_unidad_id, valor, version",
    )
    .bind(a.tenant.uuid())
    .bind(lista)
    .bind(ids)
    .bind(productos)
    .bind(&unidades)
    .bind(valores)
    .bind(&a.sub)
    .fetch_all(&mut *tx)
    .await?;
    let eventos = cambiados
        .into_iter()
        .map(|(id, producto_id, producto_unidad_id, valor, version)| {
            let p = Precio {
                lista_id: lista,
                producto_id,
                producto_unidad_id,
                valor: Some(texto(valor)),
                incluye_impuesto,
                version,
            };
            EventoNuevo::nuevo(EVENTO_PRECIO, id, version.into(), &p)
        })
        .collect::<Result<Vec<_>, _>>()?;
    encolar_lote(&mut tx, eventos).await?;

    let filas: Vec<Fila> = sqlx::query_as(
        "SELECT i.id, i.producto_id, i.producto_unidad_id, i.valor, i.version
           FROM unnest($2::uuid[]) WITH ORDINALITY AS e (unidad, n)
           JOIN items_lista i ON i.lista_id = $1 AND i.producto_unidad_id = e.unidad
          ORDER BY e.n",
    )
    .bind(lista)
    .bind(unidades)
    .fetch_all(&mut *tx)
    .await?;
    tx.confirmar().await?;
    Ok(filas
        .into_iter()
        .map(
            |(id, producto_id, producto_unidad_id, valor, version)| ItemLista {
                id,
                producto_id,
                producto_unidad_id,
                valor: texto(valor),
                version,
            },
        )
        .collect())
}

/// Quita el precio propio. La fila queda sin valor para que su versión siga
/// subiendo si se vuelve a poner.
///
/// # Errors
/// [`Error::NoEncontrado`] o los de la base.
pub async fn quitar_item(pool: &PgPool, a: &Autor, lista: Uuid, item: Uuid) -> Result<(), Error> {
    let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
    let incluye_impuesto = compartir(&mut tx, lista).await?;
    let (producto_id, producto_unidad_id, version): (Uuid, Uuid, i32) = sqlx::query_as(
        "UPDATE items_lista SET valor = NULL, version = version + 1, actualizado_en = now(), actualizado_por = $3
          WHERE id = $1 AND lista_id = $2 AND valor IS NOT NULL
         RETURNING producto_id, producto_unidad_id, version",
    )
    .bind(item)
    .bind(lista)
    .bind(&a.sub)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(Error::NoEncontrado)?;
    let p = Precio {
        lista_id: lista,
        producto_id,
        producto_unidad_id,
        valor: None,
        incluye_impuesto,
        version,
    };
    let e = EventoNuevo::nuevo(EVENTO_PRECIO, item, version.into(), &p)?;
    encolar_lote(&mut tx, vec![e]).await?;
    tx.confirmar().await?;
    Ok(())
}

/// Lee `incluye_impuesto` e impide que la cabecera cambie hasta el final.
async fn compartir(tx: &mut TxTenant, lista: Uuid) -> Result<bool, Error> {
    sqlx::query_scalar("SELECT incluye_impuesto FROM listas_precios WHERE id = $1 FOR SHARE")
        .bind(lista)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NoEncontrado)
}

fn validar_lote(items: &[ItemDatos]) -> Result<Vec<Decimal>, Error> {
    if items.is_empty() || items.len() > MAX_ITEMS {
        return Err(Error::campo(
            "items",
            format!("Debe tener de 1 a {MAX_ITEMS} ítems."),
        ));
    }
    let mut c = Campos::default();
    let mut vistas = HashSet::new();
    let mut valores = Vec::with_capacity(items.len());
    for (n, i) in items.iter().enumerate() {
        if !vistas.insert(i.producto_unidad_id) {
            c.agregar(
                format!("items[{n}].productoUnidadId"),
                "La unidad se repite en el lote.",
            );
        }
        match decimal(&i.valor) {
            Some(v) => valores.push(v),
            None => c.agregar(
                format!("items[{n}].valor"),
                "Debe ser un decimal ≥ 0, con hasta 12 enteros y 6 decimales.",
            ),
        }
    }
    c.terminar()?;
    Ok(valores)
}

/// Estado en la réplica de un ítem del lote.
#[derive(sqlx::FromRow)]
struct Estado {
    producto_activo: Option<bool>,
    producto_de_la_unidad: Option<Uuid>,
    unidad_activa: Option<bool>,
}

/// Uno por ítem, en el mismo orden.
async fn estados(tx: &mut TxTenant, items: &[ItemDatos]) -> Result<Vec<Estado>, sqlx::Error> {
    sqlx::query_as(
        "SELECT p.activo AS producto_activo, u.producto_id AS producto_de_la_unidad, u.activo AS unidad_activa
           FROM unnest($1::uuid[], $2::uuid[]) WITH ORDINALITY AS e (producto, unidad, n)
           LEFT JOIN r_productos p ON p.id = e.producto
           LEFT JOIN r_producto_unidades u ON u.id = e.unidad
          ORDER BY e.n",
    )
    .bind(items.iter().map(|i| i.producto_id).collect::<Vec<_>>())
    .bind(items.iter().map(|i| i.producto_unidad_id).collect::<Vec<_>>())
    .fetch_all(&mut **tx)
    .await
}

/// Productos que no están en la réplica, o sin la unidad pedida.
async fn faltantes(tx: &mut TxTenant, items: &[ItemDatos]) -> Result<Vec<Uuid>, Error> {
    let ids: BTreeSet<Uuid> = estados(tx, items)
        .await?
        .iter()
        .zip(items)
        .filter(|(e, _)| e.producto_activo.is_none() || e.producto_de_la_unidad.is_none())
        .map(|(_, i)| i.producto_id)
        .collect();
    Ok(ids.into_iter().collect())
}

async fn validar_unidades(tx: &mut TxTenant, items: &[ItemDatos]) -> Result<(), Error> {
    let mut c = Campos::default();
    for (n, (e, i)) in estados(tx, items).await?.iter().zip(items).enumerate() {
        match e.producto_activo {
            None => c.agregar(format!("items[{n}].productoId"), "No existe."),
            Some(false) => c.agregar(format!("items[{n}].productoId"), "Está inactivo."),
            Some(true) if e.producto_de_la_unidad != Some(i.producto_id) => c.agregar(
                format!("items[{n}].productoUnidadId"),
                "No es una unidad del producto.",
            ),
            Some(true) if e.unidad_activa != Some(true) => {
                c.agregar(format!("items[{n}].productoUnidadId"), "Está inactiva.");
            }
            Some(true) => {}
        }
    }
    c.terminar()
}

#[cfg(test)]
mod pruebas {
    use super::*;

    #[test]
    fn decimales_del_contrato() {
        for s in ["0", "0.000001", "118.50", "999999999999.999999"] {
            assert!(decimal(s).is_some(), "{s}");
        }
        for s in [
            "",
            ".5",
            "1.",
            "01",
            "-1",
            "+1",
            "1e3",
            "1.0000001",
            "1000000000000",
            "1,5",
            " 1",
            "1.2.3",
            "1_0",
        ] {
            assert!(decimal(s).is_none(), "{s}");
        }
        assert_eq!(decimal("118.50").map(texto).as_deref(), Some("118.5"));
        assert_eq!(decimal("0.000").map(texto).as_deref(), Some("0"));
    }
}
