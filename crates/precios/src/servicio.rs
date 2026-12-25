//! Arranque y apagado: migraciones, HTTP, gRPC, relay del outbox, consumidores,
//! job de vigencias y avisos de la caché.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{Router, middleware::from_fn_with_state, routing::post};
use sqlx::PgPool;
use sv_plataforma::{
    ErrorCaja,
    auth::{self, CapaGrpc, Verificador},
    datos,
    eventos::{self, ConexionNats, OpcionesRelay},
    peticion::CapaTraza,
    salud,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Server, server::TcpIncoming};

use crate::{
    MIGRACIONES,
    condiciones::CacheCondiciones,
    config::Config,
    cotizacion::Cotizador,
    graphql,
    grpc::Motor,
    http, promociones,
    proto::precios::motor_precios_service_server::MotorPreciosServiceServer,
    remotos::Remotos,
    replicas::{self, Catalogo, Organizacion},
};

/// Nombre del servicio.
pub const NOMBRE: &str = "precios";
/// El relay retiene una conexión para LISTEN y otra para el candado.
const CONEXIONES_RELAY: u32 = 3;
const LIMITE_SALUD: Duration = Duration::from_secs(2);
const LIMITE_GRPC: Duration = Duration::from_secs(30);

/// Servicio con sus conexiones abiertas y sus puertos reservados.
pub struct Servicio {
    http: TcpListener,
    grpc: TcpListener,
    app: PgPool,
    avisos: PgPool,
    relay: PgPool,
    nats_relay: ConexionNats,
    nats_consumidores: ConexionNats,
    verificador: Verificador,
    remotos: Arc<Remotos>,
    gracia: Duration,
}

impl Servicio {
    /// Migra la base, abre las conexiones y reserva los puertos.
    ///
    /// # Errors
    /// PostgreSQL no disponible, migración fallida, puerto ocupado o
    /// configuración inválida. NATS y el IdP pueden faltar: `/health/ready`
    /// lo informa.
    pub async fn preparar(cfg: Config) -> Result<Self, ErrorCaja> {
        let verificador = Verificador::nuevo(cfg.idp).await?;
        timeout(
            cfg.limite_migrar,
            datos::migrar(&cfg.dsn_owner, Some(&MIGRACIONES)),
        )
        .await
        .map_err(|_| "las migraciones no terminaron a tiempo")??;
        Ok(Self {
            app: datos::abrir(&cfg.dsn_app, cfg.conexiones).await?,
            // Aparte: LISTEN retiene la conexión.
            avisos: datos::abrir(&cfg.dsn_app, 1).await?,
            relay: datos::abrir(&cfg.dsn_relay, CONEXIONES_RELAY).await?,
            // Dos conexiones: un consumidor lento no frena al relay (R86).
            nats_relay: eventos::conectar("precios-relay", &cfg.nats).await?,
            nats_consumidores: eventos::conectar("precios-consumidores", &cfg.nats).await?,
            http: TcpListener::bind(cfg.http).await?,
            grpc: TcpListener::bind(cfg.grpc).await?,
            verificador,
            remotos: cfg.remotos,
            gracia: cfg.gracia,
        })
    }

    /// Direcciones HTTP y gRPC donde escucha.
    ///
    /// # Errors
    /// Los del sistema operativo.
    pub fn direcciones(&self) -> std::io::Result<(SocketAddr, SocketAddr)> {
        Ok((self.http.local_addr()?, self.grpc.local_addr()?))
    }

    /// Sirve hasta que se cancela; luego espera las peticiones en curso. Si una
    /// parte termina antes, detiene el resto.
    ///
    /// # Errors
    /// El de la primera parte que falló.
    pub async fn servir(self, cancelar: CancellationToken) -> Result<(), ErrorCaja> {
        let (http, grpc) = self.direcciones()?;
        let condiciones = CacheCondiciones::nueva(self.app.clone());
        tracing::info!(%http, %grpc, "escuchando");
        let rutas = rutas(
            &self.app,
            self.verificador.clone(),
            Arc::clone(&self.remotos),
            condiciones.clone(),
            vec![
                datos::chequeo(&self.app),
                eventos::chequeo(&self.nats_relay),
                self.verificador.chequeo(),
            ],
        );
        let mut partes: JoinSet<Result<(), ErrorCaja>> = JoinSet::new();
        partes.spawn({
            let fin = cancelar.clone().cancelled_owned();
            async move {
                axum::serve(self.http, rutas)
                    .with_graceful_shutdown(fin)
                    .await?;
                Ok(())
            }
        });
        partes.spawn({
            let fin = cancelar.clone().cancelled_owned();
            let motor = Motor::nuevo(
                self.app.clone(),
                Cotizador::nuevo(self.app.clone(), self.remotos, condiciones.clone()),
            );
            async move { Ok(servir_grpc(self.grpc, self.verificador, motor, fin).await?) }
        });
        partes.spawn({
            let fin = cancelar.clone();
            async move {
                eventos::correr_relay(self.relay, self.nats_relay, OpcionesRelay::default(), fin)
                    .await;
                Ok(())
            }
        });
        partes.spawn({
            let (pool, fin) = (self.app.clone(), cancelar.clone());
            async move {
                promociones::correr_vigencias(pool, fin).await;
                Ok(())
            }
        });
        partes.spawn({
            let fin = cancelar.clone();
            async move {
                condiciones.escuchar(self.avisos, fin).await;
                Ok(())
            }
        });
        partes.spawn({
            let (pool, nats, fin) = (
                self.app.clone(),
                self.nats_consumidores.clone(),
                cancelar.clone(),
            );
            async move {
                let cfg = replicas::consumidor_catalogo()?;
                Ok(eventos::consumir(pool, nats, cfg, Catalogo, fin).await?)
            }
        });
        partes.spawn({
            let fin = cancelar.clone();
            async move {
                let cfg = replicas::consumidor_organizacion()?;
                Ok(
                    eventos::consumir(self.app, self.nats_consumidores, cfg, Organizacion, fin)
                        .await?,
                )
            }
        });

        let mut resultado = Ok(());
        tokio::select! {
            () = cancelar.cancelled() => {}
            Some(r) = partes.join_next() => {
                resultado = match r {
                    Ok(Ok(())) if cancelar.is_cancelled() => Ok(()),
                    Ok(Ok(())) => Err("una parte del servicio terminó antes de tiempo".into()),
                    Ok(Err(e)) => Err(e),
                    Err(e) => Err(e.into()),
                };
                cancelar.cancel();
            }
        }
        let apagado = timeout(self.gracia, async {
            while let Some(r) = partes.join_next().await {
                let error = match r {
                    Ok(Ok(())) => continue,
                    Ok(Err(e)) => e,
                    Err(e) => e.into(),
                };
                tracing::warn!(%error, "error al apagar");
                if resultado.is_ok() {
                    resultado = Err(error);
                }
            }
        })
        .await;
        if apagado.is_err() {
            tracing::warn!("se cortaron peticiones en curso al apagar");
        }
        resultado
    }
}

/// Sirve el gRPC interno hasta `fin`. Cada llamada termina al vencer el plazo del
/// cliente (`grpc-timeout`) o [`LIMITE_GRPC`].
///
/// # Errors
/// Los del transporte.
pub async fn servir_grpc(
    oyente: TcpListener,
    v: Verificador,
    motor: Motor,
    fin: impl Future<Output = ()>,
) -> Result<(), tonic::transport::Error> {
    // Con un oyente propio, tonic ignora su `tcp_nodelay`: sin esto, en Linux cada
    // respuesta espera unos 40 ms al ACK diferido del cliente.
    let conexiones = TcpIncoming::from(oyente).with_nodelay(Some(true));
    Server::builder()
        .timeout(LIMITE_GRPC)
        .layer(CapaTraza::nueva("grpc"))
        .layer(CapaGrpc::nueva(v))
        .add_service(MotorPreciosServiceServer::new(motor))
        .serve_with_incoming_shutdown(conexiones, fin)
        .await
}

/// Rutas HTTP: salud (sin token), REST y el subgrafo. `condiciones` es la caché
/// que escucha los avisos.
pub fn rutas(
    app: &PgPool,
    v: Verificador,
    remotos: Arc<Remotos>,
    condiciones: CacheCondiciones,
    chequeos: Vec<salud::Chequeo>,
) -> Router {
    let cotizador = Cotizador::nuevo(app.clone(), Arc::clone(&remotos), condiciones);
    Router::new()
        .route("/graphql", post(graphql::atender))
        .with_state(graphql::Subgrafo::nuevo(cotizador.clone()))
        .merge(http::rutas(app.clone(), remotos, cotizador))
        .route_layer(from_fn_with_state(v, auth::autenticar))
        .merge(salud::rutas(chequeos, LIMITE_SALUD))
        .layer(CapaTraza::nueva("http"))
}

/// Espera Ctrl+C o, en Unix, SIGTERM (`docker stop`).
pub async fn senal_de_apagado() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut termino) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = termino.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}
