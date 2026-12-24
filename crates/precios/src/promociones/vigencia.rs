//! Estado de una promoción y job que anuncia cuándo empieza y termina
//! (design §6.2).

use std::time::Duration;

use serde::Serialize;
use sqlx::{PgConnection, PgPool};
use sv_plataforma::{ErrorCaja, datos::TxTenant, eventos::encolar_lote, tenant::TenantId};
use time::OffsetDateTime;
use tokio::time::{MissedTickBehavior, interval, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{evento, leer};

/// Cada cuánto corre el job.
const INTERVALO: Duration = Duration::from_secs(60);
/// Límite de cada pasada.
const LIMITE: Duration = Duration::from_secs(50);

/// Estado calculado (H-PRE-02). Que venció pesa más que la pausa.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
#[allow(missing_docs)]
pub enum Estado {
    Programada,
    Activa,
    Vencida,
    Pausada,
}

impl Estado {
    /// Rige desde `desde` (inclusive) hasta `hasta` (exclusive).
    pub(super) fn en(
        pausada: bool,
        desde: OffsetDateTime,
        hasta: OffsetDateTime,
        ahora: OffsetDateTime,
    ) -> Self {
        if hasta <= ahora {
            Self::Vencida
        } else if pausada {
            Self::Pausada
        } else if ahora < desde {
            Self::Programada
        } else {
            Self::Activa
        }
    }
}

/// De dónde sale la hora que decide el estado. En producción es la de la base:
/// con la de cada instancia, dos relojes desfasados anunciarían el inicio y el
/// fin de una promoción una y otra vez.
#[derive(Clone, Copy, Debug, Default)]
pub enum Reloj {
    /// Hora de PostgreSQL.
    #[default]
    Base,
    /// Hora dada, para las pruebas.
    Fijo(OffsetDateTime),
}

impl Reloj {
    /// Hora actual, no la del inicio de la transacción: esta pudo esperar un
    /// candado.
    pub(super) async fn ahora(
        self,
        conn: &mut PgConnection,
    ) -> Result<OffsetDateTime, sqlx::Error> {
        match self {
            Self::Base => {
                sqlx::query_scalar("SELECT clock_timestamp()")
                    .fetch_one(conn)
                    .await
            }
            Self::Fijo(t) => Ok(t),
        }
    }
}

/// Anuncia las promociones que empezaron o terminaron desde la última pasada:
/// sube su versión y encola `PromocionPublicada` o `PromocionFinalizada`.
/// Devuelve los eventos encolados.
///
/// Puede correr en varias instancias: cada empresa la atiende una sola, con un
/// *advisory lock*. Si una empresa falla, sigue con las demás.
///
/// # Errors
/// No se pudo saber qué empresas tienen cambios.
pub async fn anunciar_vigencias(pool: &PgPool, reloj: Reloj) -> Result<usize, ErrorCaja> {
    let ahora = reloj.ahora(&mut *pool.acquire().await?).await?;
    let tenants: Vec<Uuid> = sqlx::query_scalar("SELECT precios_vigencias_pendientes($1)")
        .bind(ahora)
        .fetch_all(pool)
        .await?;
    let mut total = 0_usize;
    for t in tenants {
        match anunciar(pool, TenantId::try_from(t)?, reloj).await {
            Ok(n) => total = total.saturating_add(n),
            Err(error) => {
                tracing::error!(tenant = %t, %error, "no se anunciaron vigencias; se reintenta");
            }
        }
    }
    Ok(total)
}

async fn anunciar(pool: &PgPool, tenant: TenantId, reloj: Reloj) -> Result<usize, ErrorCaja> {
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    let libre: bool = sqlx::query_scalar(
        "SELECT pg_try_advisory_xact_lock(hashtextextended('precios.vigencias:' || $1, 0))",
    )
    .bind(tenant.to_string())
    .fetch_one(&mut *tx)
    .await?;
    if !libre {
        return Ok(0); // otra instancia está con esta empresa
    }
    let ahora = reloj.ahora(&mut tx).await?;
    let ids = saldar(&mut tx, None, ahora).await?;
    let mut eventos = Vec::with_capacity(ids.len());
    for id in ids {
        let f = leer(&mut tx, id).await.map_err(|e| e.to_string())?;
        eventos.push(evento(&f.vista(ahora))?);
    }
    let n = eventos.len();
    encolar_lote(&mut tx, eventos).await?;
    tx.confirmar().await?;
    Ok(n)
}

/// Pone al día `publicada` y sube la versión de las promociones (todas o una)
/// cuyo último anuncio ya no corresponde a su estado. Devuelve cuáles; a quien
/// llama le toca encolar el evento.
pub(super) async fn saldar(
    tx: &mut TxTenant,
    id: Option<Uuid>,
    ahora: OffsetDateTime,
) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "UPDATE promociones
            SET publicada = NOT publicada, version = version + 1, actualizado_en = now()
          WHERE publicada <> promocion_activa(pausada, vigente_desde, vigente_hasta, $1)
            AND ($2::uuid IS NULL OR id = $2)
         RETURNING id",
    )
    .bind(ahora)
    .bind(id)
    .fetch_all(&mut **tx)
    .await
}

/// Corre [`anunciar_vigencias`] al empezar y cada minuto hasta que se cancele.
pub async fn correr_vigencias(pool: PgPool, cancelar: CancellationToken) {
    let mut reloj = interval(INTERVALO);
    reloj.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let siempre = async {
        loop {
            reloj.tick().await;
            match timeout(LIMITE, anunciar_vigencias(&pool, Reloj::Base)).await {
                Ok(Ok(0)) => {}
                Ok(Ok(eventos)) => tracing::info!(eventos, "vigencias anunciadas"),
                Ok(Err(error)) => tracing::error!(%error, "job de vigencias"),
                Err(_) => tracing::error!("job de vigencias fuera de tiempo"),
            }
        }
    };
    // Al cancelar se deshace la transacción en curso.
    tokio::select! {
        () = cancelar.cancelled() => {}
        () = siempre => {}
    }
}

#[cfg(test)]
mod pruebas {
    use time::Duration as D;

    use super::*;

    #[test]
    fn estados() {
        let t = OffsetDateTime::UNIX_EPOCH;
        let (desde, hasta) = (t, t + D::hours(1));
        let en = |pausada, ahora| Estado::en(pausada, desde, hasta, ahora);
        let casi = hasta - D::microseconds(1);
        assert_eq!(en(false, desde - D::microseconds(1)), Estado::Programada);
        assert_eq!(en(false, desde), Estado::Activa);
        assert_eq!(en(false, casi), Estado::Activa);
        assert_eq!(en(false, hasta), Estado::Vencida);
        assert_eq!(en(true, desde - D::hours(1)), Estado::Pausada);
        assert_eq!(en(true, casi), Estado::Pausada);
        assert_eq!(en(true, hasta), Estado::Vencida);
    }
}
