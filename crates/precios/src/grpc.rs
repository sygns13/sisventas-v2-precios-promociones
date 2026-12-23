//! gRPC interno `sv.precios.v1.MotorPreciosService` (design §3.1).

use sv_plataforma::auth::{ErrorAuth, Principal, tenant_de_servicio};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::proto::precios::{
    CalcularImpuestosRequest, CalcularImpuestosResponse, CotizarRequest, CotizarResponse,
    SolicitarSnapshotsRequest, SolicitarSnapshotsResponse,
    motor_precios_service_server::MotorPreciosService,
};

/// Implementación del servicio. Por ahora solo autoriza: `Cotizar` y
/// `CalcularImpuestos` llegan en T7 y `SolicitarSnapshots` en T5.
#[derive(Clone, Copy, Debug, Default)]
pub struct Motor;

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

fn tenant(p: &Principal, id: &str) -> Result<(), Status> {
    let id = Uuid::parse_str(id)
        .ok()
        .filter(|t| !t.is_nil())
        .ok_or_else(|| Status::invalid_argument("tenant_id: debe ser un UUID"))?;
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
        autorizar(&req, "precios:snapshots")?;
        Err(Status::unimplemented(
            "SolicitarSnapshots aún no está disponible",
        ))
    }
}
