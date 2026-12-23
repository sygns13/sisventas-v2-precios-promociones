use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use sqlx::{
    AssertSqlSafe, Connection as _, Executor as _, PgConnection, PgPool, migrate::Migrator,
};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _, core::WaitFor, runners::AsyncRunner as _,
};
use uuid::Uuid;

use super::{Compartido, imagen};
use crate::datos;

/// PostgreSQL en Testcontainers.
pub struct Postgres {
    _contenedor: ContainerAsync<GenericImage>,
    servidor: String,
    clave: String,
    n: AtomicU32,
}

/// Base con los roles de la plataforma, como los crea
/// `plataforma/postgres/init/10-databases.sh`.
pub struct Bd {
    /// DSN de `<nombre>_owner` (DDL).
    pub owner: String,
    /// DSN de `<nombre>_app` (DML bajo RLS).
    pub app: String,
    /// DSN de `<nombre>_relay` (BYPASSRLS, solo outbox).
    pub relay: String,
    _postgres: Arc<Postgres>,
}

static COMPARTIDO: Compartido<Postgres> = Compartido::nuevo();

/// PostgreSQL compartido por las pruebas del binario. Requiere Docker.
pub async fn postgres() -> Arc<Postgres> {
    COMPARTIDO.obtener(Postgres::iniciar()).await
}

impl Postgres {
    async fn iniciar() -> Self {
        let (nombre, etiqueta) = imagen("SV_IMG_POSTGRES", "postgres:18.7-trixie");
        let clave = Uuid::new_v4().simple().to_string();
        let c = GenericImage::new(nombre, etiqueta)
            .with_exposed_port(5432.into())
            // El primer "ready" es del servidor temporal de initdb.
            .with_wait_for(WaitFor::message_on_stdout(
                "PostgreSQL init process complete",
            ))
            .with_env_var("POSTGRES_PASSWORD", &clave)
            .with_startup_timeout(Duration::from_secs(120))
            .start()
            .await
            .expect("iniciar postgres (¿Docker está corriendo?)");
        let servidor = format!(
            "{}:{}",
            c.get_host().await.unwrap(),
            c.get_host_port_ipv4(5432).await.unwrap()
        );
        let p = Self {
            _contenedor: c,
            servidor,
            clave,
            n: AtomicU32::new(0),
        };
        for _ in 0..100 {
            if PgConnection::connect(&p.dsn("postgres", &p.clave, "postgres"))
                .await
                .is_ok()
            {
                return p;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("postgres no aceptó conexiones");
    }

    fn dsn(&self, usuario: &str, clave: &str, bd: &str) -> String {
        format!(
            "postgres://{usuario}:{clave}@{}/{bd}?sslmode=disable",
            self.servidor
        )
    }

    async fn como_superusuario(&self, bd: &str, sentencias: String) {
        let mut c = PgConnection::connect(&self.dsn("postgres", &self.clave, bd))
            .await
            .unwrap();
        // Una por una: CREATE DATABASE no admite ir en una transacción implícita.
        for s in sentencias.split(';').filter(|s| !s.trim().is_empty()) {
            c.execute(AssertSqlSafe(s.to_owned())).await.unwrap();
        }
        c.close().await.unwrap();
    }

    /// Crea una base nueva con sus tres roles.
    pub async fn bd(self: &Arc<Self>) -> Bd {
        let b = format!("prueba_{}", self.n.fetch_add(1, Ordering::Relaxed));
        let clave = Uuid::new_v4().simple().to_string();
        let limites = "NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION";
        // Mismas sentencias que plataforma/postgres/init/10-databases.sh.
        self.como_superusuario(
            "postgres",
            format!(
                "CREATE ROLE {b}_owner LOGIN {limites} NOBYPASSRLS PASSWORD '{clave}';
                 CREATE ROLE {b}_app LOGIN {limites} NOBYPASSRLS NOINHERIT PASSWORD '{clave}';
                 CREATE ROLE {b}_relay LOGIN {limites} BYPASSRLS NOINHERIT PASSWORD '{clave}';
                 CREATE DATABASE {b} OWNER {b}_owner ENCODING 'UTF8' TEMPLATE template0;
                 REVOKE ALL ON DATABASE {b} FROM PUBLIC;
                 GRANT CONNECT ON DATABASE {b} TO {b}_app, {b}_relay"
            ),
        )
        .await;
        let defecto = format!("ALTER DEFAULT PRIVILEGES FOR ROLE {b}_owner IN SCHEMA public GRANT");
        self.como_superusuario(
            &b,
            format!(
                "ALTER SCHEMA public OWNER TO {b}_owner;
                 REVOKE ALL ON SCHEMA public FROM PUBLIC;
                 GRANT USAGE ON SCHEMA public TO {b}_app, {b}_relay;
                 {defecto} SELECT, INSERT, UPDATE, DELETE ON TABLES TO {b}_app;
                 {defecto} USAGE, SELECT ON SEQUENCES TO {b}_app;
                 {defecto} EXECUTE ON FUNCTIONS TO {b}_app"
            ),
        )
        .await;
        let dsn = |rol: &str| self.dsn(&format!("{b}_{rol}"), &clave, &b);
        Bd {
            owner: dsn("owner"),
            app: dsn("app"),
            relay: dsn("relay"),
            _postgres: Arc::clone(self),
        }
    }
}

impl Bd {
    /// Aplica [`datos::migrar`] con el rol owner.
    pub async fn migrar(&self, servicio: Option<&Migrator>) {
        datos::migrar(&self.owner, servicio).await.unwrap();
    }

    /// Pool del rol `<svc>_app`.
    pub async fn pool_app(&self) -> PgPool {
        datos::abrir(&self.app, 5).await.unwrap()
    }

    /// Pool del rol `<svc>_relay`.
    pub async fn pool_relay(&self) -> PgPool {
        datos::abrir(&self.relay, 5).await.unwrap()
    }
}
