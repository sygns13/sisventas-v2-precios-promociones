use std::{net::TcpListener, sync::Arc, time::Duration};

use async_nats::jetstream::stream::{Config, StorageType};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _, core::WaitFor, runners::AsyncRunner as _,
};

use super::{Compartido, imagen};
use crate::eventos::{ConexionNats, ConfigNats, conectar};

/// NATS con JetStream en Testcontainers. El puerto del host es fijo: sobrevive a
/// [`Self::detener`] y [`Self::reanudar`].
pub struct Nats {
    contenedor: ContainerAsync<GenericImage>,
    url: String,
}

static COMPARTIDO: Compartido<Nats> = Compartido::nuevo();

/// NATS compartido por las pruebas del binario (no detenerlo: para caos,
/// [`Nats::iniciar`]). Usar contextos distintos por prueba.
pub async fn nats() -> Arc<Nats> {
    COMPARTIDO.obtener(Nats::iniciar()).await
}

impl Nats {
    /// Levanta un NATS propio.
    pub async fn iniciar() -> Self {
        let (nombre, etiqueta) = imagen("SV_IMG_NATS", "nats:2.15.3-alpine");
        // Libre ahora; entre soltarlo y usarlo podría tomarlo otro proceso, y
        // entonces el arranque falla de forma visible.
        let puerto = TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .unwrap()
            .port();
        let contenedor = GenericImage::new(nombre, etiqueta)
            .with_wait_for(WaitFor::message_on_stderr("Server is ready"))
            .with_cmd(["-js", "-sd", "/data"])
            .with_mapped_port(puerto, 4222.into())
            .with_startup_timeout(Duration::from_secs(60))
            .start()
            .await
            .expect("iniciar nats (¿Docker está corriendo?)");
        let url = format!("nats://{}:{puerto}", contenedor.get_host().await.unwrap());
        Self { contenedor, url }
    }

    /// Detiene el servidor: los clientes quedan reconectando.
    pub async fn detener(&self) {
        self.contenedor.stop_with_timeout(Some(5)).await.unwrap();
    }

    /// Lo arranca otra vez, con sus streams.
    pub async fn reanudar(&self) {
        self.contenedor.start().await.unwrap();
    }

    /// URL del servidor (`SV_NATS_URL`).
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Conexión nueva, ya establecida.
    pub async fn conectar(&self) -> ConexionNats {
        let c = conectar(
            "prueba",
            &ConfigNats {
                url: self.url.clone(),
                credenciales: None,
            },
        )
        .await
        .unwrap();
        for _ in 0..100 {
            if c.js.query_account().await.is_ok() {
                return c;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("NATS no respondió");
    }

    /// Crea el stream de cada contexto como `plataforma/nats/streams`
    /// (`sv.<ctx>.>`, archivo, duplicados 2 min) y el de la DLQ (`sv.dlq.>`).
    pub async fn crear_streams(&self, c: &ConexionNats, contextos: &[&str]) {
        for ctx in contextos.iter().chain(&["dlq"]) {
            c.js.create_or_update_stream(Config {
                name: ctx.to_uppercase(),
                subjects: vec![format!("sv.{ctx}.>")],
                storage: StorageType::File,
                duplicate_window: Duration::from_secs(120),
                ..Default::default()
            })
            .await
            .unwrap();
        }
    }
}
