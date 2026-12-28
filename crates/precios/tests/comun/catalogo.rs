//! Catálogo falso por gRPC, con el token de la cuenta de servicio.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::Router;
use precios::{
    proto::catalogo::{
        self as pb,
        catalogo_service_server::{CatalogoService, CatalogoServiceServer},
    },
    remotos::Remotos,
};
use sv_plataforma::{auth::ConfigServicio, config::Entorno};
use tokio::net::TcpListener;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::TcpIncoming},
};
use uuid::Uuid;

/// Productos por empresa y pedidos recibidos.
#[derive(Clone, Default)]
pub struct CatalogoFalso {
    pub productos: Arc<Mutex<Vec<(Uuid, pb::Producto)>>>,
    pub pedidos: Arc<Mutex<Vec<pb::ObtenerProductosRequest>>>,
}

impl CatalogoFalso {
    /// Sirve en un puerto libre; devuelve la URL.
    pub async fn iniciar(&self) -> String {
        let oyente = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", oyente.local_addr().unwrap());
        tokio::spawn(
            Server::builder()
                .add_service(CatalogoServiceServer::new(self.clone()))
                .serve_with_incoming(TcpIncoming::from(oyente)),
        );
        url
    }
}

/// Clientes con un IdP que da `token-de-servicio`.
pub async fn remotos(url: &str) -> Remotos {
    let token = Router::new().route(
        "/token",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({"access_token": "token-de-servicio", "expires_in": 600}))
        }),
    );
    let oyente = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_token = format!("http://{}/token", oyente.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(oyente, token).await.unwrap() });
    let cuenta = ConfigServicio::desde_entorno(Entorno::con_busqueda("SV_IDP", |v| {
        Some(match v {
            "SV_IDP_TOKEN_URL" => url_token.clone(),
            "SV_IDP_CLIENT_ID" => "svc-precios".into(),
            "SV_IDP_CLIENT_SECRET" => "x".into(),
            _ => return None,
        })
    }))
    .unwrap();
    Remotos::nuevos(url, url, Duration::from_secs(5), cuenta).unwrap()
}

/// Producto activo con una unidad base y una caja del factor indicado.
pub fn producto(id: Uuid, base: Uuid, caja: Uuid, factor: &str) -> pb::Producto {
    let unidad = |id: Uuid, nombre: &str, factor: &str, es_base| pb::ProductoUnidad {
        id: id.to_string(),
        nombre: nombre.into(),
        abreviatura: nombre.into(),
        factor: factor.into(),
        es_base,
        activo: true,
        ..Default::default()
    };
    pb::Producto {
        id: id.to_string(),
        codigo: format!("P-{}", id.simple()),
        nombre: "Recién creado".into(),
        categoria_id: Uuid::now_v7().to_string(),
        afectacion_igv: "10".into(),
        isc: Some(pb::Isc {
            sistema: "02".into(),
            valor: Some(pb::isc::Valor::Monto("2.25".into())),
            precio_sugerido: None,
        }),
        activo: true,
        version: 5,
        unidades: vec![
            unidad(base, "Unidad", "1", true),
            unidad(caja, "Caja", factor, false),
        ],
        ..Default::default()
    }
}

#[tonic::async_trait]
impl CatalogoService for CatalogoFalso {
    type ListarProductosTenantStream =
        futures_util::stream::Empty<Result<pb::ListarProductosTenantResponse, Status>>;

    async fn obtener_productos(
        &self,
        p: Request<pb::ObtenerProductosRequest>,
    ) -> Result<Response<pb::ObtenerProductosResponse>, Status> {
        if p.metadata()
            .get("authorization")
            .is_none_or(|t| t != "Bearer token-de-servicio")
        {
            return Err(Status::unauthenticated("sin token"));
        }
        let p = p.into_inner();
        if p.ids.is_empty() || p.ids.len() > 500 {
            return Err(Status::invalid_argument("ids: de 1 a 500"));
        }
        let productos = self
            .productos
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, x)| t.to_string() == p.tenant_id && p.ids.contains(&x.id))
            .map(|(_, x)| x.clone())
            .collect();
        self.pedidos.lock().unwrap().push(p);
        Ok(Response::new(pb::ObtenerProductosResponse { productos }))
    }

    async fn listar_productos_tenant(
        &self,
        _: Request<pb::ListarProductosTenantRequest>,
    ) -> Result<Response<Self::ListarProductosTenantStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn solicitar_snapshots(
        &self,
        _: Request<pb::SolicitarSnapshotsRequest>,
    ) -> Result<Response<pb::SolicitarSnapshotsResponse>, Status> {
        Err(Status::unimplemented(""))
    }
}
