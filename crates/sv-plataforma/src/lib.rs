//! Base común de los servicios Rust de la v2: equivalente mínimo de `libs-go`
//! (`01-plataforma` design §4) con el mismo contrato: DDL de outbox, inbox e
//! idempotencia, sobre CloudEvents, *claims* del token y métricas `sv.*`.
//!
//! - [`config`]: variables de entorno (prefijo `SV`).
//! - [`obs`]: `tracing` JSON con enmascarado y OpenTelemetry por OTLP. Se inicia
//!   primero: las métricas se atan al proveedor global en su primer uso.
//! - [`auth`]: verificación del JWT, [`auth::Principal`] y permisos (ADR-019).
//! - [`datos`]: pool, transacciones por tenant con RLS y migraciones (ADR-005).
//! - [`eventos`]: outbox, relay y consumidor idempotente (ADR-015).
//! - [`idem`]: `Idempotency-Key` en los comandos REST.
//! - [`peticion`]: *span* de cada petición HTTP o gRPC, con la traza del llamador.
//! - [`salud`]: `/health/live` y `/health/ready`.
//! - `testkit` (*feature* `testkit`): apoyo de pruebas.

pub mod auth;
pub mod config;
pub mod datos;
pub mod eventos;
pub mod idem;
pub mod obs;
pub mod peticion;
pub mod problema;
pub mod salud;
pub mod tenant;
#[cfg(feature = "testkit")]
pub mod testkit;

/// Error de cualquier origen, para fronteras donde solo se registra.
pub type ErrorCaja = Box<dyn std::error::Error + Send + Sync>;
