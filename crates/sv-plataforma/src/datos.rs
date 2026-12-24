//! PostgreSQL con `sqlx`: pool, transacciones por tenant con RLS (ADR-005) y
//! migraciones.
//!
//! Roles (`plataforma/postgres/init/10-databases.sh`): el pool de la aplicación
//! usa `<svc>_app` (sin DDL ni BYPASSRLS), [`migrar`] usa `<svc>_owner` y el
//! relay del outbox, `<svc>_relay`.

use std::{
    ops::{Deref, DerefMut},
    str::FromStr,
    time::Duration,
};

use sqlx::{
    Connection, PgConnection, PgPool, Postgres, Transaction,
    migrate::{MigrateError, Migrator},
    postgres::{PgConnectOptions, PgPoolOptions},
};
use uuid::Uuid;

use crate::{salud::Chequeo, tenant::TenantId};

/// SQLSTATE `insufficient_privilege`; incluye la violación de una política RLS.
pub const CODIGO_SIN_PRIVILEGIO: &str = "42501";
/// SQLSTATE `unique_violation`.
pub const CODIGO_UNICO: &str = "23505";

/// Espera máxima para obtener una conexión.
const ESPERA_CONEXION: Duration = Duration::from_secs(5);

/// Clave del *advisory lock* de las migraciones: la misma de `libs-go/datos`.
const CANDADO_MIGRAR: i64 = 0x5356_4D49_4752_4154; // "SVMIGRAT"

/// DDL común (outbox, inbox, idempotencia y `plataforma.habilitar_rls`): copia
/// del bloque `Up` de `libs-go/datos/migraciones` (`task contratos:sync`).
static PLATAFORMA: Migrator = sqlx::migrate!("./migraciones");

/// Abre el pool y verifica la conexión. Las sesiones usan UTC (ADR-012).
///
/// # Errors
/// DSN inválido o base no disponible.
pub async fn abrir(dsn: &str, conexiones: u32) -> Result<PgPool, sqlx::Error> {
    let opciones = PgConnectOptions::from_str(dsn)?.options([("timezone", "UTC")]);
    PgPoolOptions::new()
        .max_connections(conexiones)
        .acquire_timeout(ESPERA_CONEXION)
        .connect_with(opciones)
        .await
}

/// Chequeo `postgres` para `/health/ready`.
#[must_use]
pub fn chequeo(pool: &PgPool) -> Chequeo {
    let pool = pool.clone();
    Chequeo::nuevo("postgres", move || {
        let pool = pool.clone();
        async move {
            sqlx::query("SELECT 1").execute(&pool).await?;
            Ok(())
        }
    })
}

/// Indica si `error` es de PostgreSQL con ese SQLSTATE.
#[must_use]
pub fn es_codigo(error: &sqlx::Error, codigo: &str) -> bool {
    error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .is_some_and(|c| c == codigo)
}

/// Evento que causó los cambios de una transacción (lo fija el consumidor).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Causa {
    pub(crate) id: Uuid,
    pub(crate) correlacion: Uuid,
}

/// Transacción con `app.tenant_id` fijado: las políticas RLS solo dejan ver y
/// escribir filas de ese tenant. Es la única forma de encolar eventos.
///
/// Se usa como conexión: `query.execute(&mut **tx)` (o `&mut *tx` si es el
/// valor). Sin [`Self::confirmar`] se deshace al soltarla.
pub struct TxTenant {
    tx: Transaction<'static, Postgres>,
    tenant: TenantId,
    pub(crate) causa: Option<Causa>,
}

impl TxTenant {
    /// Abre la transacción y fija el tenant (`SET LOCAL app.tenant_id`).
    ///
    /// # Errors
    /// Los de la base de datos.
    pub async fn iniciar(pool: &PgPool, tenant: TenantId) -> Result<Self, sqlx::Error> {
        Self::fijar(pool.begin().await?, tenant).await
    }

    /// Como [`Self::iniciar`], pero todas las lecturas ven el mismo estado
    /// (REPEATABLE READ): para recorrer datos por páginas.
    ///
    /// # Errors
    /// Los de la base de datos.
    pub async fn iniciar_instantanea(pool: &PgPool, tenant: TenantId) -> Result<Self, sqlx::Error> {
        let tx = pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        Self::fijar(tx, tenant).await
    }

    async fn fijar(
        mut tx: Transaction<'static, Postgres>,
        tenant: TenantId,
    ) -> Result<Self, sqlx::Error> {
        // SET LOCAL no acepta parámetros; set_config(..., true) es equivalente.
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(tenant.to_string())
            .execute(&mut *tx)
            .await?;
        Ok(Self {
            tx,
            tenant,
            causa: None,
        })
    }

    /// Tenant de la transacción.
    #[must_use]
    pub fn tenant(&self) -> TenantId {
        self.tenant
    }

    /// COMMIT.
    ///
    /// # Errors
    /// Los de la base de datos.
    pub async fn confirmar(self) -> Result<(), sqlx::Error> {
        self.tx.commit().await
    }

    /// ROLLBACK explícito (soltarla también deshace, pero al reutilizar la conexión).
    ///
    /// # Errors
    /// Los de la base de datos.
    pub async fn revertir(self) -> Result<(), sqlx::Error> {
        self.tx.rollback().await
    }
}

impl Deref for TxTenant {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.tx
    }
}

impl DerefMut for TxTenant {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.tx
    }
}

/// Aplica con el DSN de `<svc>_owner` el DDL común y luego las migraciones del
/// servicio, con historiales separados en el esquema `plataforma` (sin acceso
/// para `_app`).
///
/// Un *advisory lock* cubre todo: dos réplicas que arrancan a la vez migran una
/// tras otra. No tiene límite de tiempo propio: acotarlo con
/// [`tokio::time::timeout`].
///
/// # Errors
/// Base no disponible, migración fallida o ya aplicada con otro contenido.
pub async fn migrar(dsn: &str, servicio: Option<&Migrator>) -> Result<(), MigrateError> {
    let mut conn = PgConnection::connect(dsn).await?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(CANDADO_MIGRAR)
        .execute(&mut conn)
        .await?;
    // CREATE SCHEMA IF NOT EXISTS no es seguro en concurrencia: va bajo el candado.
    sqlx::query("CREATE SCHEMA IF NOT EXISTS plataforma")
        .execute(&mut conn)
        .await?;
    aplicar(&PLATAFORMA, "plataforma.sqlx_plataforma", &mut conn).await?;
    if let Some(m) = servicio {
        aplicar(m, "plataforma.sqlx_servicio", &mut conn).await?;
    }
    // El candado es de sesión: se libera al cerrar, también si algo falló antes.
    conn.close().await?;
    Ok(())
}

async fn aplicar(
    origen: &Migrator,
    tabla: &'static str,
    conn: &mut PgConnection,
) -> Result<(), MigrateError> {
    let mut m = Migrator::with_migrations(origen.iter().cloned().collect());
    m.dangerous_set_table_name(tabla);
    m.run(conn).await
}
