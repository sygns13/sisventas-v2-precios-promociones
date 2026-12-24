//! gRPC interno `sv.precios.v1.MotorPreciosService` (design §3.1).

use sqlx::PgPool;
use sv_plataforma::auth::{ErrorAuth, Principal, tenant_de_servicio};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::listas::{ErrorSnapshots, solicitar_snapshots};
use crate::proto::precios::{
    CalcularImpuestosRequest, CalcularImpuestosResponse, CotizarRequest, CotizarResponse,
    SolicitarSnapshotsRequest, SolicitarSnapshotsResponse,
    motor_precios_service_server::MotorPreciosService,
};

/// Implementación del servicio. `Cotizar` y `CalcularImpuestos` por ahora solo
/// autorizan: llegan en T7.
#[derive(Clone, Debug)]
pub struct Motor {
    pool: PgPool,
}

impl Motor {
    /// Con el pool del rol `precios_app`.
    #[must_use]
    pub fn nuevo(pool: PgPool) -> Self {
        Self { pool }
    }
}

/// Solo cuentas de servicio con el permiso (PRE-R8).
fn autorizar<T>(req: &Request<T>, permiso: &str) -> Result<Principal, Status> {
    let p = req
        .extensions()
        .get::<Principal>()
        .ok_or(ErrorAuth::SinToken)?;
    if !p.servicio {
        return Err(ErrorAuth::NoServicio.into());
    }
    p.autorizar(&[permiso])?;
    Ok(p.clone())
}

fn uuid(campo: &str, id: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(id)
        .ok()
        .filter(|t| !t.is_nil())
        .ok_or_else(|| Status::invalid_argument(format!("{campo}: debe ser un UUID")))
}

fn tenant(p: &Principal, id: &str) -> Result<(), Status> {
    let id = uuid("tenant_id", id)?;
    tenant_de_servicio(p, id)?;
    Ok(())
}

#[tonic::async_trait]
impl MotorPreciosService for Motor {
    async fn cotizar(
        &self,
        req: Request<CotizarRequest>,
    ) -> Result<Response<CotizarResponse>, Status> {
        let p = autorizar(&req, "precios:cotizar")?;
        tenant(&p, &req.get_ref().tenant_id)?;
        Err(Status::unimplemented("Cotizar aún no está disponible"))
    }

    async fn calcular_impuestos(
        &self,
        req: Request<CalcularImpuestosRequest>,
    ) -> Result<Response<CalcularImpuestosResponse>, Status> {
        let p = autorizar(&req, "precios:calcular-impuestos")?;
        tenant(&p, &req.get_ref().tenant_id)?;
        Err(Status::unimplemented(
            "CalcularImpuestos aún no está disponible",
        ))
    }

    async fn solicitar_snapshots(
        &self,
        req: Request<SolicitarSnapshotsRequest>,
    ) -> Result<Response<SolicitarSnapshotsResponse>, Status> {
        let p = autorizar(&req, "precios:snapshots")?;
        let tenants = &req.get_ref().tenant_ids;
        if tenants.is_empty() {
            p.autorizar(&["precios:snapshots-todos"])?;
        }
        let tenants = tenants
            .iter()
            .map(|t| uuid("tenant_ids", t))
            .collect::<Result<Vec<_>, _>>()?;
        let n = solicitar_snapshots(&self.pool, &tenants)
            .await
            .map_err(|e| match e {
                ErrorSnapshots::Desconocido(_) => Status::not_found(e.to_string()),
                ErrorSnapshots::Interno(error) => {
                    tracing::error!(%error, "SolicitarSnapshots");
                    Status::internal("error interno")
                }
            })?;
        Ok(Response::new(SolicitarSnapshotsResponse {
            eventos_encolados: i32::try_from(n).unwrap_or(i32::MAX),
        }))
    }
}
