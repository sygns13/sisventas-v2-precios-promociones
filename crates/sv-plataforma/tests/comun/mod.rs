//! Apoyo común de las pruebas de integración.
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{future::Future, time::Duration};

use sqlx::{PgPool, migrate::Migrator};
use sv_plataforma::{
    datos::TxTenant,
    tenant::TenantId,
    testkit::{Bd, postgres},
};
use uuid::Uuid;

pub static MIGRACIONES: Migrator = sqlx::migrate!("tests/migraciones");

pub async fn bd() -> Bd {
    let bd = postgres().await.bd().await;
    bd.migrar(Some(&MIGRACIONES)).await;
    bd
}

pub fn tenant(id: Uuid) -> TenantId {
    TenantId::try_from(id).unwrap()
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

pub async fn insertar_producto(pool: &PgPool, t: TenantId, id: Uuid, nombre: &str) {
    let mut tx = TxTenant::iniciar(pool, t).await.unwrap();
    sqlx::query("INSERT INTO productos (tenant_id, id, nombre) VALUES ($1, $2, $3)")
        .bind(t.uuid())
        .bind(id)
        .bind(nombre)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.confirmar().await.unwrap();
}

pub async fn contar_productos(pool: &PgPool, t: TenantId) -> i64 {
    let mut tx = TxTenant::iniciar(pool, t).await.unwrap();
    sqlx::query_scalar("SELECT count(*) FROM productos")
        .fetch_one(&mut *tx)
        .await
        .unwrap()
}
