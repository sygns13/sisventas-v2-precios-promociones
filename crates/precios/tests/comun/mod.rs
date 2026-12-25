//! Apoyo común de las pruebas de integración.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

pub mod app;
pub mod casos;
pub mod catalogo;
pub mod grpc;
pub mod sql;

use std::{fs, future::Future, path::PathBuf, time::Duration};

use precios::MIGRACIONES;
use serde_json::Value;
use sqlx::PgPool;
use sv_plataforma::{
    datos::TxTenant,
    eventos::{Evento, Manejador},
    tenant::TenantId,
    testkit::{Bd, postgres},
};
use uuid::Uuid;

pub async fn bd() -> Bd {
    let bd = postgres().await.bd().await;
    bd.migrar(Some(&MIGRACIONES)).await;
    bd
}

pub fn contratos() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../contratos")
}

pub fn json(ruta: &str) -> Value {
    let ruta = contratos().join(ruta);
    let texto = fs::read_to_string(&ruta).unwrap_or_else(|e| panic!("{}: {e}", ruta.display()));
    serde_json::from_str(&texto).unwrap()
}

/// Ejemplo del contrato, con otra empresa, id nuevo y los cambios de `editar`.
pub fn evento(ejemplo: &str, tenant: Uuid, editar: impl FnOnce(&mut Value)) -> Evento {
    let mut v = json(&format!("eventos/{ejemplo}.v1.json"));
    v["tenantid"] = tenant.to_string().into();
    v["id"] = Uuid::now_v7().to_string().into();
    editar(&mut v);
    Evento::de_json(v.to_string().as_bytes()).unwrap()
}

/// Aplica el evento como el consumidor: en una transacción de su empresa.
pub async fn aplicar(pool: &PgPool, m: &impl Manejador, e: &Evento) {
    let mut tx = TxTenant::iniciar(pool, e.tenant).await.unwrap();
    m.manejar(&mut tx, e).await.unwrap();
    tx.confirmar().await.unwrap();
}

/// Filas de `tabla` que ve la empresa, como JSON y en orden de `orden`.
pub async fn filas(pool: &PgPool, tenant: Uuid, tabla: &str, orden: &str) -> Vec<Value> {
    let t = TenantId::try_from(tenant).unwrap();
    let mut tx = TxTenant::iniciar(pool, t).await.unwrap();
    let sql = format!("SELECT to_jsonb(x) FROM {tabla} x ORDER BY {orden}");
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_all(&mut *tx)
        .await
        .unwrap()
}

/// Validador del esquema de un evento de Precios, con `format` activo.
pub fn esquema(evento: &str) -> jsonschema::Validator {
    struct Copia;
    impl jsonschema::Retrieve for Copia {
        fn retrieve(
            &self,
            uri: &jsonschema::Uri<String>,
        ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
            let ruta = uri.as_str().split("contratos.test/").nth(1).unwrap();
            Ok(json(ruta))
        }
    }
    let ruta = format!("eventos/precios/{evento}.v1.schema.json");
    jsonschema::options()
        .with_base_uri(format!("https://contratos.test/{ruta}"))
        .with_retriever(Copia)
        .should_validate_formats(true)
        .build(&json(&ruta))
        .unwrap()
}

/// Eventos del outbox de la empresa, en orden y validados contra su contrato.
/// `(tipo corto, data)`.
pub async fn eventos(pool: &PgPool, tenant: Uuid) -> Vec<(String, Value)> {
    let mut esquemas = std::collections::HashMap::new();
    let mut r = vec![];
    for f in filas(pool, tenant, "outbox", "creado_en, id").await {
        let sobre = f["payload"].clone();
        let tipo = f["tipo"]
            .as_str()
            .unwrap()
            .split('.')
            .nth(3)
            .unwrap()
            .to_owned();
        let e = esquemas
            .entry(tipo.clone())
            .or_insert_with(|| esquema(&tipo));
        let errores: Vec<String> = e.iter_errors(&sobre).map(|e| e.to_string()).collect();
        assert!(errores.is_empty(), "{tipo}: {errores:?}");
        r.push((tipo, sobre["data"].clone()));
    }
    r
}

/// Borra los eventos ya revisados (con el rol owner no: RLS forzada).
pub async fn vaciar_outbox(pool: &PgPool, tenant: Uuid) {
    let mut tx = TxTenant::iniciar(pool, TenantId::try_from(tenant).unwrap())
        .await
        .unwrap();
    sqlx::query("DELETE FROM outbox")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.confirmar().await.unwrap();
}

/// Espera hasta 30 s a que `f` dé verdadero.
pub async fn hasta<F: Future<Output = bool>>(que: &str, f: impl Fn() -> F) {
    for _ in 0..300 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no ocurrió en 30 s: {que}");
}
