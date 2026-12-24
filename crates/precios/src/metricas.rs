//! Métricas de la cotización (design §7). En Prometheus:
//! `precios_cotizar_duracion_seconds`, `precios_cotizar_lineas` y
//! `precios_cache_aciertos_ratio`.

use std::{
    sync::{
        LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use opentelemetry::{
    KeyValue, global,
    metrics::{Histogram, ObservableGauge},
};

static CONSULTAS: AtomicU64 = AtomicU64::new(0);
static ACIERTOS: AtomicU64 = AtomicU64::new(0);

struct Metricas {
    duracion: Histogram<f64>,
    lineas: Histogram<u64>,
    /// Se conserva para que siga registrada.
    _aciertos: ObservableGauge<f64>,
}

static METRICAS: LazyLock<Metricas> = LazyLock::new(|| {
    let m = global::meter("precios");
    Metricas {
        duracion: m
            .f64_histogram("precios.cotizar.duracion")
            .with_unit("s")
            .with_description("Duración de Cotizar por resultado (ok, rechazo, peticion, error, cancelada)")
            // PRE-NF1: p95 < 20 ms; Ventas espera hasta 300 ms.
            .with_boundaries(vec![
                0.001, 0.0025, 0.005, 0.01, 0.015, 0.02, 0.03, 0.05, 0.1, 0.3, 1.0, 5.0,
            ])
            .build(),
        lineas: m
            .u64_histogram("precios.cotizar.lineas")
            .with_description("Líneas por cotización")
            .with_boundaries(vec![1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0])
            .build(),
        _aciertos: m
            .f64_observable_gauge("precios.cache.aciertos")
            .with_unit("1")
            .with_description("Consultas a la caché de condiciones que no leyeron la base, desde la última exportación")
            .with_callback(|o| {
                let aciertos = ACIERTOS.swap(0, Ordering::Relaxed);
                if let Some(r) = razon(aciertos, CONSULTAS.swap(0, Ordering::Relaxed)) {
                    o.observe(r, &[]);
                }
            })
            .build(),
    }
});

/// `None` si no hubo consultas.
#[allow(clippy::float_arithmetic, clippy::cast_precision_loss)] // no es dinero
fn razon(aciertos: u64, consultas: u64) -> Option<f64> {
    (consultas > 0).then(|| (aciertos as f64 / consultas as f64).min(1.0))
}

/// Cuenta una consulta a la caché de condiciones.
pub(crate) fn cache(acierto: bool) {
    CONSULTAS.fetch_add(1, Ordering::Relaxed);
    if acierto {
        ACIERTOS.fetch_add(1, Ordering::Relaxed);
    }
}

/// Mide una cotización. Se registra al soltarla: también si el cliente se fue o
/// venció su plazo.
pub(crate) struct Medida {
    inicio: Instant,
    pub(crate) resultado: &'static str,
}

impl Medida {
    pub(crate) fn iniciar(lineas: usize) -> Self {
        METRICAS
            .lineas
            .record(u64::try_from(lineas).unwrap_or(u64::MAX), &[]);
        Self {
            inicio: Instant::now(),
            resultado: "cancelada",
        }
    }
}

impl Drop for Medida {
    fn drop(&mut self) {
        METRICAS.duracion.record(
            self.inicio.elapsed().as_secs_f64(),
            &[KeyValue::new("resultado", self.resultado)],
        );
    }
}

#[cfg(test)]
mod pruebas {
    use super::*;

    #[test]
    fn razon_de_aciertos() {
        assert_eq!(razon(0, 0), None);
        assert_eq!(razon(0, 4), Some(0.0));
        assert_eq!(razon(3, 4), Some(0.75));
        // Un acierto contado entre las dos lecturas.
        assert_eq!(razon(5, 4), Some(1.0));
    }
}
