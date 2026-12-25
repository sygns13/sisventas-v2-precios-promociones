//! Lo que el motor necesita además del precio y los productos: tasas,
//! promociones vigentes, tope del descuento manual y monto del ICBPER.
//!
//! Se guarda en memoria por empresa. Cada cambio confirmado en la base avisa a
//! todas las instancias (`NOTIFY`, migración `00005`), que descartan lo
//! guardado; si se pierde un aviso, vence solo.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use moka::sync::Cache;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgListener, types::Json};
use sv_calculo::{Beneficio, Contexto, Promocion, Regla, Tasa};
use sv_plataforma::{ErrorCaja, datos::TxTenant, tenant::TenantId};
use time::{Date, Duration as Lapso, OffsetDateTime, Time};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{descuentos::Topes, listas::lima, metricas};

const CANAL: &str = "precios_condiciones";
/// Validez de lo guardado si no llega ningún aviso.
const VALIDEZ: Duration = Duration::from_secs(60);
const MAX_EMPRESAS: u64 = 10_000;
/// Se guardan también las promociones que vencieron hace poco, para los
/// documentos con fecha anterior a hoy.
const VENCIDAS: Lapso = Lapso::days(30);
const ESPERA_RECONEXION: Duration = Duration::from_secs(5);

/// Documento por calcular.
#[derive(Clone, Copy, Debug)]
pub struct Consulta<'a> {
    /// `None` = solo las promociones de todos los establecimientos.
    pub establecimiento: Option<Uuid>,
    /// Fecha de emisión.
    pub fecha: Date,
    /// Roles del usuario, para el tope del descuento manual.
    pub roles: &'a [String],
}

/// Condiciones de un documento.
#[derive(Clone, Debug)]
pub struct Condiciones {
    fecha: Date,
    tope: Option<Decimal>,
    monto_icbper: Option<Decimal>,
    promociones: Vec<Promocion>,
    empresa: Arc<Empresa>,
}

impl Condiciones {
    /// Entrada del motor.
    #[must_use]
    pub fn contexto(&self) -> Contexto<'_> {
        Contexto {
            fecha: self.fecha,
            tope_descuento_porcentaje: self.tope,
            monto_icbper: self.monto_icbper,
            tasas: &self.empresa.tasas,
            promociones: &self.promociones,
        }
    }

    /// Entrada del motor sin promociones ni tope: una compra, o el precio de una
    /// unidad.
    #[must_use]
    pub fn contexto_sin_descuentos(&self) -> Contexto<'_> {
        Contexto {
            tope_descuento_porcentaje: None,
            promociones: &[],
            ..self.contexto()
        }
    }
}

/// Lo que se guarda de una empresa. La vigencia se decide al consultar.
#[derive(Debug)]
struct Empresa {
    tasas: Vec<Tasa>,
    topes: Topes,
    montos_icbper: Vec<(Date, Option<Date>, Decimal)>,
    /// No pausadas y que vencen después de `desde`. Vacío si el módulo
    /// `PROMOCIONES` está apagado (ADR-014).
    promociones: Vec<Vigencia>,
    desde: OffsetDateTime,
}

#[derive(Debug)]
struct Vigencia {
    desde: OffsetDateTime,
    hasta: OffsetDateTime,
    /// `None` = todos.
    establecimientos: Option<Vec<Uuid>>,
    promocion: Promocion,
}

/// Condiciones de cada empresa, en memoria. Clonarla comparte lo guardado.
#[derive(Clone, Debug)]
pub struct CacheCondiciones {
    pool: PgPool,
    empresas: Cache<Uuid, Arc<Empresa>>,
    /// Sube con cada descarte: una lectura que empezó antes no se guarda.
    descartes: Arc<AtomicU64>,
}

impl CacheCondiciones {
    /// Con el pool del rol `precios_app`.
    #[must_use]
    pub fn nueva(pool: PgPool) -> Self {
        Self {
            pool,
            empresas: Cache::builder()
                .max_capacity(MAX_EMPRESAS)
                .time_to_live(VALIDEZ)
                .build(),
            descartes: Arc::default(),
        }
    }

    /// Condiciones del documento en el instante `ahora`.
    ///
    /// Con fecha de hoy (Lima), las promociones que rigen en `ahora`; con otra,
    /// las que rigen en algún momento de ese día. Una pausada no rige nunca.
    ///
    /// # Errors
    /// Los de la base.
    pub async fn consultar(
        &self,
        tenant: TenantId,
        c: Consulta<'_>,
        ahora: OffsetDateTime,
    ) -> Result<Condiciones, ErrorCaja> {
        let (inicio, fin) = tramo(c.fecha, ahora);
        let empresa = self.empresa(tenant, inicio, ahora).await?;
        let promociones = empresa
            .promociones
            .iter()
            .filter(|p| p.desde <= fin && inicio < p.hasta)
            .filter(|p| match (&p.establecimientos, &c.establecimiento) {
                (None, _) => true,
                (Some(es), Some(e)) => es.contains(e),
                (Some(_), None) => false,
            })
            .map(|p| p.promocion.clone())
            .collect();
        let monto_icbper = empresa
            .montos_icbper
            .iter()
            .find(|(desde, hasta, _)| *desde <= c.fecha && hasta.is_none_or(|h| c.fecha <= h))
            .map(|(_, _, monto)| *monto);
        Ok(Condiciones {
            fecha: c.fecha,
            tope: empresa.topes.para(c.roles),
            monto_icbper,
            promociones,
            empresa,
        })
    }

    async fn empresa(
        &self,
        tenant: TenantId,
        inicio: OffsetDateTime,
        ahora: OffsetDateTime,
    ) -> Result<Arc<Empresa>, ErrorCaja> {
        let clave = tenant.uuid();
        let guardada = self.empresas.get(&clave).filter(|e| e.desde <= inicio);
        metricas::cache(guardada.is_some());
        if let Some(e) = guardada {
            return Ok(e);
        }
        let desde = ahora.saturating_sub(VENCIDAS);
        if inicio < desde {
            // Fecha antigua: poco frecuente, no se guarda.
            return Ok(Arc::new(leer(&self.pool, tenant, inicio).await?));
        }
        let antes = self.descartes.load(Ordering::SeqCst);
        let e = Arc::new(leer(&self.pool, tenant, desde).await?);
        if self.descartes.load(Ordering::SeqCst) == antes {
            self.empresas.insert(clave, Arc::clone(&e));
            // El aviso pudo llegar entre la comparación y el guardado.
            if self.descartes.load(Ordering::SeqCst) != antes {
                self.empresas.invalidate(&clave);
            }
        }
        Ok(e)
    }

    /// Descarta lo guardado de una empresa, o de todas.
    fn descartar(&self, tenant: Option<Uuid>) {
        // Primero la cuenta: ver `empresa`.
        self.descartes.fetch_add(1, Ordering::SeqCst);
        match tenant {
            Some(t) => self.empresas.invalidate(&t),
            None => self.empresas.invalidate_all(),
        }
    }

    /// Escucha los avisos de la base hasta que se cancele. `avisos` es un pool
    /// de una conexión, que queda ocupada.
    pub async fn escuchar(&self, avisos: PgPool, cancelar: CancellationToken) {
        let siempre = async {
            loop {
                if let Err(error) = self.escuchar_una_vez(&avisos).await {
                    tracing::warn!(%error, "sin avisos de cambios: la caché solo vence por tiempo");
                }
                sleep(ESPERA_RECONEXION).await;
            }
        };
        tokio::select! {
            () = cancelar.cancelled() => {}
            () = siempre => {}
        }
    }

    async fn escuchar_una_vez(&self, avisos: &PgPool) -> Result<(), sqlx::Error> {
        let mut l = PgListener::connect_with(avisos).await?;
        l.listen(CANAL).await?;
        // Al empezar y tras una reconexión (None) pudo perderse alguno.
        self.descartar(None);
        loop {
            let aviso = l.try_recv().await?;
            self.descartar(aviso.and_then(|a| a.payload().parse().ok()));
        }
    }
}

/// Instantes extremos en que una promoción debe regir para contar: `ahora` si la
/// fecha es la de hoy; si no, todo ese día en Lima.
fn tramo(fecha: Date, ahora: OffsetDateTime) -> (OffsetDateTime, OffsetDateTime) {
    if ahora.to_offset(lima()).date() == fecha {
        return (ahora, ahora);
    }
    let inicio = fecha.with_time(Time::MIDNIGHT).assume_offset(lima());
    let fin = inicio.saturating_add(Lapso::days(1) - Lapso::microseconds(1));
    (inicio, fin)
}

type FilaTasa = (String, String, Decimal, Date, Option<Date>, bool, i32);

#[derive(sqlx::FromRow)]
struct FilaPromocion {
    id: Uuid,
    version: i32,
    tipo: String,
    regla: Json<Value>,
    beneficio_tipo: String,
    beneficio_valor: Decimal,
    vigente_desde: OffsetDateTime,
    vigente_hasta: OffsetDateTime,
    todos_establecimientos: bool,
    establecimiento_ids: Vec<Uuid>,
}

impl TryFrom<FilaPromocion> for Vigencia {
    type Error = ErrorCaja;

    fn try_from(f: FilaPromocion) -> Result<Self, ErrorCaja> {
        let regla: Regla = serde_json::from_value(json!({"tipo": f.tipo, "regla": f.regla.0}))?;
        let beneficio = match f.beneficio_tipo.as_str() {
            "PORCENTAJE" => Beneficio::Porcentaje(f.beneficio_valor),
            _ => Beneficio::MontoUnitario(f.beneficio_valor),
        };
        // Último día en que rige: `hasta` es exclusive.
        let ultimo = f.vigente_hasta.saturating_sub(Lapso::microseconds(1));
        Ok(Self {
            desde: f.vigente_desde,
            hasta: f.vigente_hasta,
            establecimientos: (!f.todos_establecimientos).then_some(f.establecimiento_ids),
            promocion: Promocion {
                id: f.id.to_string(),
                version: f.version,
                regla,
                beneficio,
                vigente_hasta: ultimo.to_offset(lima()).date(),
            },
        })
    }
}

/// Lee todo con el mismo estado de la base.
async fn leer(
    pool: &PgPool,
    tenant: TenantId,
    desde: OffsetDateTime,
) -> Result<Empresa, ErrorCaja> {
    let mut tx = TxTenant::iniciar_instantanea(pool, tenant).await?;
    let tasas: Vec<FilaTasa> = sqlx::query_as(
        "SELECT codigo_tributo, nombre, porcentaje, vigente_desde, vigente_hasta, predeterminada, version
           FROM r_tasas ORDER BY id",
    )
    .fetch_all(&mut *tx)
    .await?;
    let topes = Topes::leer(&mut tx).await?;
    let montos_icbper =
        sqlx::query_as("SELECT vigente_desde, vigente_hasta, monto FROM montos_icbper ORDER BY 1")
            .fetch_all(&mut *tx)
            .await?;
    // Sin réplica del módulo no se sabe si está encendido: no hay promociones.
    let promociones: Vec<FilaPromocion> = sqlx::query_as(
        "SELECT p.id, p.version, p.tipo, p.regla, p.beneficio_tipo, p.beneficio_valor, p.vigente_desde,
                p.vigente_hasta, p.todos_establecimientos,
                ARRAY(SELECT e.establecimiento_id FROM promocion_establecimientos e
                       WHERE e.promocion_id = p.id) AS establecimiento_ids
           FROM promociones p
          WHERE NOT p.pausada AND p.vigente_hasta > $1 AND (SELECT t.promociones_on FROM r_tenant t)
          ORDER BY p.id",
    )
    .bind(desde)
    .fetch_all(&mut *tx)
    .await?;
    tx.revertir().await?;
    Ok(Empresa {
        tasas: tasas
            .into_iter()
            .map(
                |(codigo_tributo, nombre, porcentaje, desde, hasta, predeterminada, version)| {
                    Tasa {
                        codigo_tributo,
                        nombre,
                        porcentaje,
                        vigente_desde: desde,
                        vigente_hasta: hasta,
                        predeterminada,
                        version,
                    }
                },
            )
            .collect(),
        topes,
        montos_icbper,
        promociones: promociones
            .into_iter()
            .map(Vigencia::try_from)
            .collect::<Result<_, _>>()?,
        desde,
    })
}

#[cfg(test)]
mod pruebas {
    use time::macros::{date, datetime};

    use super::*;

    #[test]
    fn hoy_es_un_instante_y_otra_fecha_un_dia() {
        // 23:30 en Lima; en UTC ya es el 16.
        let ahora = datetime!(2026-12-16 04:30 UTC);
        assert_eq!(tramo(date!(2026 - 12 - 15), ahora), (ahora, ahora));
        assert_eq!(
            tramo(date!(2026 - 12 - 16), ahora),
            (
                datetime!(2026-12-16 05:00 UTC),
                datetime!(2026-12-17 04:59:59.999999 UTC)
            )
        );
        assert!(tramo(Date::MAX, ahora).0 <= tramo(Date::MAX, ahora).1);
        assert!(tramo(Date::MIN, ahora).0 <= tramo(Date::MIN, ahora).1);
    }
}
