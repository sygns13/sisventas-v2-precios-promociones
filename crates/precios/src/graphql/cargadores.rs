//! Cargas por lote de una petición: los campos de todas las filas de una página
//! se resuelven juntos, sin repetir la consulta por fila (CAT-NF2).

use std::{collections::HashMap, hash::Hash};

use async_graphql::dataloader::Loader;
use rust_decimal::Decimal;
use sqlx::PgPool;
use sv_calculo::{CodigoError, Destino, la_mayor, que_alcanzan};
use sv_plataforma::{ErrorCaja, datos::TxTenant, tenant::TenantId};
use time::OffsetDateTime;
use uuid::Uuid;

use super::de_hoy;
use crate::{
    condiciones,
    cotizacion::{Cotizador, unitarios},
    listas::{self, Consulta, ListaPrecios, hoy, lima, resolver_con_datos},
    promociones::{self, Estado, Promocion},
};

/// Lee por lotes los datos de una empresa.
pub struct Cargador {
    cotizador: Cotizador,
    tenant: TenantId,
}

/// Falló la carga; el detalle ya está en el log.
#[derive(Clone, Copy, Debug)]
pub struct ErrorCarga;

/// Precio de hoy de una unidad (H-PRE-01).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PrecioDe {
    pub unidad: Uuid,
    pub establecimiento: Option<Uuid>,
    pub lista: Option<Uuid>,
}

/// Promoción que destaca un producto.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PromocionDe {
    pub producto: Uuid,
    pub establecimiento: Option<Uuid>,
}

/// Lista por id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ListaDe(pub Uuid);

/// Nombre de un producto, categoría o marca.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct NombreDe(pub Uuid);

/// Precio que rige, con y sin impuestos.
#[derive(Clone, Copy, Debug)]
pub struct Precio {
    pub valor_unitario: Decimal,
    pub precio_con_impuesto: Decimal,
    pub lista: Uuid,
    pub derivado: bool,
}

impl Cargador {
    pub fn nuevo(cotizador: &Cotizador, tenant: TenantId) -> Self {
        Self {
            cotizador: cotizador.clone(),
            tenant,
        }
    }

    fn pool(&self) -> &PgPool {
        &self.cotizador.pool
    }

    async fn precios(
        &self,
        claves: &[PrecioDe],
    ) -> Result<HashMap<PrecioDe, Result<Precio, CodigoError>>, ErrorCaja> {
        let mut tx = TxTenant::iniciar(self.pool(), self.tenant).await?;
        let mut filas = vec![];
        for ((establecimiento, lista), unidades) in
            agrupar(claves, |c| ((c.establecimiento, c.lista), c.unidad))
        {
            let consulta = Consulta {
                establecimiento,
                fecha: hoy(),
                lista,
            };
            for (unidad, p) in resolver_con_datos(&mut tx, consulta, &unidades).await? {
                let clave = PrecioDe {
                    unidad,
                    establecimiento,
                    lista,
                };
                filas.push((clave, p));
            }
        }
        // Antes de la caché, que puede necesitar otra conexión.
        tx.revertir().await?;
        if filas.is_empty() {
            return Ok(HashMap::new());
        }
        let condiciones = de_hoy(&self.cotizador, self.tenant).await?;
        filas
            .into_iter()
            .map(|(clave, p)| {
                let lista = p.precio.lista_id.parse()?;
                let derivado = p.precio.valor.is_none();
                let r = unitarios(&condiciones, p.precio, p.fiscal).map(|(valor, precio)| Precio {
                    valor_unitario: valor,
                    precio_con_impuesto: precio,
                    lista,
                    derivado,
                });
                Ok((clave, r))
            })
            .collect()
    }

    async fn promociones(
        &self,
        claves: &[PromocionDe],
    ) -> Result<HashMap<PromocionDe, Promocion>, ErrorCaja> {
        #[derive(sqlx::FromRow)]
        struct Fila {
            id: Uuid,
            ahora: OffsetDateTime,
            categoria_id: Uuid,
            marca_id: Option<Uuid>,
            unidad_base: Option<Uuid>,
        }
        let ids: Vec<Uuid> = claves.iter().map(|c| c.producto).collect();
        let mut tx = TxTenant::iniciar(self.pool(), self.tenant).await?;
        let filas: Vec<Fila> = sqlx::query_as(
            "SELECT p.id, clock_timestamp() AS ahora, p.categoria_id, p.marca_id, b.id AS unidad_base
               FROM unnest($1::uuid[]) AS e
               JOIN LATERAL (SELECT * FROM r_productos WHERE id = e LIMIT 1) p ON true
               LEFT JOIN LATERAL (SELECT u.id FROM r_producto_unidades u
                                   WHERE u.producto_id = p.id AND u.es_base LIMIT 1) b ON true",
        )
        .bind(ids)
        .fetch_all(&mut *tx)
        .await?;
        tx.revertir().await?;
        let Some(ahora) = filas.first().map(|f| f.ahora) else {
            return Ok(HashMap::new());
        };
        let productos: HashMap<Uuid, Fila> = filas.into_iter().map(|f| (f.id, f)).collect();
        let fecha = ahora.to_offset(lima()).date();

        let mut elegidas: HashMap<PromocionDe, Uuid> = HashMap::new();
        for (establecimiento, de_ahi) in agrupar(claves, |c| (c.establecimiento, c.producto)) {
            let consulta = condiciones::Consulta {
                establecimiento,
                fecha,
                roles: &[],
            };
            let condiciones = self
                .cotizador
                .condiciones
                .consultar(self.tenant, consulta, ahora)
                .await?;
            let promociones = condiciones.contexto().promociones;
            let alcanzan: Vec<_> = de_ahi
                .iter()
                .filter_map(|id| productos.get(id))
                .map(|p| {
                    let (id, categoria) = (p.id.to_string(), p.categoria_id.to_string());
                    let marca = p.marca_id.map(|m| m.to_string());
                    let destino = Destino {
                        producto_id: &id,
                        categoria_id: Some(&categoria),
                        marca_id: marca.as_deref(),
                    };
                    (p, que_alcanzan(promociones, destino))
                })
                .collect();
            // El precio solo hace falta para elegir.
            let unidades: Vec<Uuid> = alcanzan
                .iter()
                .filter(|(_, ps)| ps.len() > 1)
                .filter_map(|(p, _)| p.unidad_base)
                .collect();
            let precios = self
                .precios_de_lista(establecimiento, fecha, &unidades)
                .await?;
            for (p, ps) in alcanzan {
                let precio = p.unidad_base.and_then(|u| precios.get(&u).copied());
                if let Some(mayor) = la_mayor(&ps, precio) {
                    let clave = PromocionDe {
                        producto: p.id,
                        establecimiento,
                    };
                    elegidas.insert(clave, mayor.id.parse()?);
                }
            }
        }
        if elegidas.is_empty() {
            return Ok(HashMap::new());
        }
        let ids: Vec<Uuid> = elegidas.values().copied().collect();
        // La caché puede ir un instante atrás: solo salen las que siguen activas.
        let promociones: HashMap<Uuid, Promocion> =
            promociones::por_ids(self.pool(), self.tenant, &ids)
                .await?
                .into_iter()
                .filter(|p| p.estado == Estado::Activa)
                .map(|p| (p.id, p))
                .collect();
        Ok(elegidas
            .into_iter()
            .filter_map(|(clave, id)| Some((clave, promociones.get(&id)?.clone())))
            .collect())
    }

    /// Precio de cada unidad en la base de su lista, sin impuestos agregados.
    async fn precios_de_lista(
        &self,
        establecimiento: Option<Uuid>,
        fecha: time::Date,
        unidades: &[Uuid],
    ) -> Result<HashMap<Uuid, Decimal>, sqlx::Error> {
        if unidades.is_empty() {
            return Ok(HashMap::new());
        }
        let consulta = Consulta {
            establecimiento,
            fecha,
            lista: None,
        };
        let mut tx = TxTenant::iniciar(self.pool(), self.tenant).await?;
        let r = resolver_con_datos(&mut tx, consulta, unidades).await?;
        Ok(r.into_iter()
            .filter_map(|(u, p)| Some((u, p.precio.precio(p.fiscal.factor).ok()?)))
            .collect())
    }

    async fn nombres(&self, ids: &[Uuid]) -> Result<HashMap<NombreDe, String>, sqlx::Error> {
        let mut tx = TxTenant::iniciar(self.pool(), self.tenant).await?;
        let filas: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT id, nombre FROM r_productos WHERE id = ANY($1)
             UNION ALL SELECT id, nombre FROM r_referencias WHERE id = ANY($1)",
        )
        .bind(ids)
        .fetch_all(&mut *tx)
        .await?;
        Ok(filas.into_iter().map(|(id, n)| (NombreDe(id), n)).collect())
    }
}

/// Junta las claves que se resuelven con la misma consulta.
fn agrupar<C, G: Eq + Hash>(
    claves: &[C],
    partir: impl Fn(&C) -> (G, Uuid),
) -> HashMap<G, Vec<Uuid>> {
    let mut r: HashMap<G, Vec<Uuid>> = HashMap::new();
    for c in claves {
        let (grupo, id) = partir(c);
        r.entry(grupo).or_default().push(id);
    }
    r
}

fn registrar(error: impl Into<ErrorCaja>) -> ErrorCarga {
    tracing::error!(error = %error.into(), "carga del subgrafo");
    ErrorCarga
}

impl Loader<PrecioDe> for Cargador {
    type Value = Result<Precio, CodigoError>;
    type Error = ErrorCarga;

    async fn load(
        &self,
        claves: &[PrecioDe],
    ) -> Result<HashMap<PrecioDe, Self::Value>, ErrorCarga> {
        self.precios(claves).await.map_err(registrar)
    }
}

impl Loader<PromocionDe> for Cargador {
    type Value = Promocion;
    type Error = ErrorCarga;

    async fn load(
        &self,
        claves: &[PromocionDe],
    ) -> Result<HashMap<PromocionDe, Promocion>, ErrorCarga> {
        self.promociones(claves).await.map_err(registrar)
    }
}

impl Loader<ListaDe> for Cargador {
    type Value = ListaPrecios;
    type Error = ErrorCarga;

    async fn load(&self, claves: &[ListaDe]) -> Result<HashMap<ListaDe, ListaPrecios>, ErrorCarga> {
        let ids: Vec<Uuid> = claves.iter().map(|c| c.0).collect();
        let r = listas::por_ids(self.pool(), self.tenant, &ids).await;
        let r = r.map_err(registrar)?;
        Ok(r.into_iter().map(|l| (ListaDe(l.id), l)).collect())
    }
}

impl Loader<NombreDe> for Cargador {
    type Value = String;
    type Error = ErrorCarga;

    async fn load(&self, claves: &[NombreDe]) -> Result<HashMap<NombreDe, String>, ErrorCarga> {
        let ids: Vec<Uuid> = claves.iter().map(|c| c.0).collect();
        self.nombres(&ids).await.map_err(registrar)
    }
}
