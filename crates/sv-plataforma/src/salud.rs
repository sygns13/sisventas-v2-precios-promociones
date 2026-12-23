//! Salud del servicio: `GET /health/live` y `GET /health/ready`, con la misma
//! respuesta que `libs-go/httpx`.

use std::{future::Future, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use futures_util::future::{BoxFuture, join_all};
use serde_json::{Map, Value, json};

use crate::{ErrorCaja, problema::Problema};

type Prueba = dyn Fn() -> BoxFuture<'static, Result<(), ErrorCaja>> + Send + Sync;

/// Verificación de una dependencia para `/health/ready`.
#[derive(Clone)]
pub struct Chequeo {
    nombre: &'static str,
    prueba: Arc<Prueba>,
}

impl Chequeo {
    /// Chequeo con nombre; `prueba` se ejecuta en cada `/health/ready`.
    pub fn nuevo<F, Fut>(nombre: &'static str, prueba: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ErrorCaja>> + Send + 'static,
    {
        Self {
            nombre,
            prueba: Arc::new(move || Box::pin(prueba())),
        }
    }
}

/// Rutas de salud. Los chequeos corren en paralelo, cada uno con `limite`. El
/// detalle de un fallo va al log, no a la respuesta.
pub fn rutas<S: Clone + Send + Sync + 'static>(
    chequeos: Vec<Chequeo>,
    limite: Duration,
) -> Router<S> {
    let chequeos: Arc<[Chequeo]> = chequeos.into();
    Router::new()
        .route(
            "/health/live",
            get(|| async { Json(json!({"status": "ok"})) }),
        )
        .route(
            "/health/ready",
            get(move || listo(Arc::clone(&chequeos), limite)),
        )
}

async fn listo(chequeos: Arc<[Chequeo]>, limite: Duration) -> Response {
    let resultados = join_all(chequeos.iter().map(|c| async move {
        let r = match tokio::time::timeout(limite, (c.prueba)()).await {
            Ok(r) => r,
            Err(e) => Err(e.into()),
        };
        if let Err(error) = &r {
            tracing::warn!(check = c.nombre, %error, "check de salud falló");
        }
        (c.nombre, r.is_ok())
    }))
    .await;
    let ok = resultados.iter().all(|(_, ok)| *ok);
    let detalle: Map<String, Value> = resultados
        .into_iter()
        .map(|(n, ok)| (n.to_owned(), if ok { "ok" } else { "fallo" }.into()))
        .collect();
    if ok {
        Json(json!({"status": "ok", "checks": detalle})).into_response()
    } else {
        Problema::nuevo(StatusCode::SERVICE_UNAVAILABLE, "Servicio no disponible.")
            .en("/health/ready")
            .con("checks", detalle.into())
            .into_response()
    }
}
