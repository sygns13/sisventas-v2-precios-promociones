//! Apoyo de pruebas de los servicios Rust, portado de `libs-go/testkit` y
//! `libs-go/auth/testkit`: PostgreSQL y NATS en Testcontainers, un IdP falso y
//! la batería de seguridad ([`Bateria`]). Falla con pánico, como una aserción.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::missing_panics_doc
)]

mod bateria;
mod idp;
mod nats;
mod postgres;

use std::sync::{Arc, Weak};

use tokio::sync::Mutex;
use uuid::{Uuid, uuid};

pub use bateria::{Bateria, Resultado, llamada_http};
pub use idp::{Alg, Claims, IdpFalso, alterar, claim_tenant, sin_firma};
pub use nats::{Nats, nats};
pub use postgres::{Bd, Postgres, postgres};

/// Tenants sintéticos: los mismos de `libs-go`.
pub const TENANT_A: Uuid = uuid!("0193a1c0-0000-7000-8000-00000000000a");
/// Segundo tenant sintético.
pub const TENANT_B: Uuid = uuid!("0193a1c0-0000-7000-8000-00000000000b");

/// Contenedor compartido por las pruebas en curso del binario: el último que lo
/// suelta lo elimina (el crate no tiene Ryuk, y un `static` no se destruye).
struct Compartido<T>(Mutex<Weak<T>>);

impl<T> Compartido<T> {
    const fn nuevo() -> Self {
        Self(Mutex::const_new(Weak::new()))
    }

    async fn obtener(&self, iniciar: impl Future<Output = T>) -> Arc<T> {
        let mut g = self.0.lock().await;
        if let Some(c) = g.upgrade() {
            return c;
        }
        let c = Arc::new(iniciar.await);
        *g = Arc::downgrade(&c);
        c
    }
}

/// Imagen de `variable` o la de `plataforma/versions.env` copiada en `defecto`.
fn imagen(variable: &str, defecto: &str) -> (String, String) {
    let i = std::env::var(variable).unwrap_or_else(|_| defecto.to_owned());
    let (nombre, etiqueta) = i.rsplit_once(':').expect("imagen con etiqueta");
    (nombre.to_owned(), etiqueta.to_owned())
}
