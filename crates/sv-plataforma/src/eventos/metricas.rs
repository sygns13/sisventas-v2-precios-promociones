//! Métricas de eventos: mismos nombres y atributos que `libs-go/eventos`, que
//! alimentan los tableros y la alerta de la DLQ. Se atan al proveedor global en
//! el primer uso: [`crate::obs::iniciar`] va antes.

use std::sync::LazyLock;

use opentelemetry::{
    global,
    metrics::{Counter, Histogram},
};

pub(super) struct Metricas {
    pub(super) publicados: Counter<u64>,
    pub(super) errores_relay: Counter<u64>,
    pub(super) latencia: Histogram<f64>,
    pub(super) procesados: Counter<u64>,
    pub(super) dlq: Counter<u64>,
}

pub(super) static METRICAS: LazyLock<Metricas> = LazyLock::new(|| {
    let m = global::meter("sv-plataforma/eventos");
    Metricas {
        publicados: m
            .u64_counter("sv.outbox.publicados")
            .with_description("Eventos del outbox publicados en NATS (duplicado: JetStream ya lo tenía)")
            .build(),
        errores_relay: m
            .u64_counter("sv.outbox.errores")
            .with_description("Fallos del relay por motivo: lote (NATS o BD no disponibles) o sin_stream (ningún stream captura el subject)")
            .build(),
        latencia: m
            .f64_histogram("sv.outbox.latencia")
            .with_unit("s")
            .with_description("Desde el INSERT en outbox hasta el PubAck de JetStream")
            .with_boundaries(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
            ])
            .build(),
        procesados: m
            .u64_counter("sv.eventos.procesados")
            .with_description("Mensajes procesados por consumidor y resultado (ok, duplicado, reintento, dlq, dlq_fallida)")
            .build(),
        dlq: m
            .u64_counter("sv.eventos.dlq")
            .with_description("Eventos que agotaron sus intentos, por consumidor; publicado=false: no se pudo publicar en la DLQ y JetStream no lo volverá a entregar (alerta)")
            .build(),
    }
});
