//! Identificador de la empresa (tenant) de una operación (ADR-005).

use std::fmt;

use serde::{Serialize, Serializer};
use uuid::Uuid;

/// Empresa de la operación: un UUID que nunca es nulo.
///
/// Sale del token ([`crate::auth::Principal`]), del evento que se consume o, en
/// llamadas de servicio a servicio, del parámetro validado con
/// [`crate::auth::tenant_de_servicio`]. Nunca del cuerpo de una petición.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TenantId(Uuid);

/// El UUID del tenant es nulo.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("tenant vacío")]
pub struct TenantVacio;

impl TenantId {
    /// UUID del tenant.
    #[must_use]
    pub fn uuid(self) -> Uuid {
        self.0
    }
}

impl TryFrom<Uuid> for TenantId {
    type Error = TenantVacio;

    fn try_from(id: Uuid) -> Result<Self, TenantVacio> {
        if id.is_nil() {
            return Err(TenantVacio);
        }
        Ok(Self(id))
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for TenantId {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(s)
    }
}
