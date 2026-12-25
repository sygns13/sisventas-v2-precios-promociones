//! Cuenta las consultas SQL que hace el hilo de la prueba.

use std::{cell::RefCell, fmt, sync::Once};

use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt as _},
};

thread_local! {
    static TEXTOS: RefCell<Vec<String>> = const { RefCell::new(vec![]) };
}

/// Cada `tokio::test` usa un solo hilo: ve también las consultas de las tareas de
/// la petición y ninguna de otra prueba. El suscriptor es global: con uno por
/// hilo, `tracing` puede dejar apagado un evento que otro hilo registró antes.
pub struct Consultas;

struct Capa;

struct Texto(String);

impl Visit for Texto {
    fn record_debug(&mut self, campo: &Field, v: &dyn fmt::Debug) {
        if ["summary", "db.statement"].contains(&campo.name()) {
            self.0.push_str(&format!("{v:?} "));
        }
    }
}

impl<S: Subscriber> Layer<S> for Capa {
    fn on_event(&self, e: &Event<'_>, _: Context<'_, S>) {
        if e.metadata().target() == "sqlx::query" {
            let mut t = Texto(String::new());
            e.record(&mut t);
            TEXTOS.with_borrow_mut(|v| v.push(t.0));
        }
    }
}

impl Consultas {
    pub fn contar() -> Self {
        static UNA_VEZ: Once = Once::new();
        UNA_VEZ.call_once(|| {
            let s = tracing_subscriber::registry().with(Capa);
            tracing::subscriber::set_global_default(s).unwrap();
        });
        TEXTOS.take();
        Self
    }

    /// Las que leen datos, sin las de abrir y cerrar la transacción. Empieza de
    /// nuevo.
    pub fn de_datos(&self) -> Vec<String> {
        let mut t = TEXTOS.take();
        t.retain(|t| t.contains("FROM "));
        t
    }
}
