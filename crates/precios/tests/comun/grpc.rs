//! Cliente gRPC del motor, como el de Ventas y Compras.

use precios::proto::precios::{
    self as pb, CalcularImpuestosRequest, CalcularImpuestosResponse, CotizarRequest,
    CotizarResponse, LineaCosto, LineaEntrada, descuento_manual::Valor,
    motor_precios_service_client::MotorPreciosServiceClient,
};
use prost::Message;
use sv_plataforma::testkit::IdpFalso;
use tonic::{Request, Status, transport::Channel};
use uuid::Uuid;

use super::app::PRINCIPAL;

pub struct Cliente {
    canal: Channel,
    ventas: String,
    compras: String,
}

impl Cliente {
    pub async fn nuevo(url: &str, idp: &IdpFalso) -> Self {
        let canal = Channel::from_shared(url.to_owned()).unwrap();
        Self {
            canal: canal.connect().await.unwrap(),
            ventas: idp.firmar(&idp.servicio("svc-ventas")),
            compras: idp.firmar(&idp.servicio("svc-compras")),
        }
    }

    pub async fn cotizar(&self, v: CotizarRequest) -> Result<CotizarResponse, Status> {
        self.cotizar_con(Request::new(v)).await
    }

    pub async fn cotizar_con(
        &self,
        mut p: Request<CotizarRequest>,
    ) -> Result<CotizarResponse, Status> {
        firmar(&mut p, &self.ventas);
        let r = MotorPreciosServiceClient::new(self.canal.clone())
            .cotizar(p)
            .await?;
        Ok(r.into_inner())
    }

    pub async fn impuestos(
        &self,
        c: CalcularImpuestosRequest,
    ) -> Result<CalcularImpuestosResponse, Status> {
        let mut p = Request::new(c);
        firmar(&mut p, &self.compras);
        let r = MotorPreciosServiceClient::new(self.canal.clone())
            .calcular_impuestos(p)
            .await?;
        Ok(r.into_inner())
    }
}

fn firmar<T>(p: &mut Request<T>, token: &str) {
    p.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
}

/// Un vendedor en el establecimiento principal.
pub fn venta(tenant: Uuid, lineas: Vec<LineaEntrada>) -> CotizarRequest {
    CotizarRequest {
        tenant_id: tenant.to_string(),
        establecimiento_id: PRINCIPAL.to_string(),
        fecha: "2026-12-15".into(),
        lineas,
        roles_usuario: vec!["vendedor".into()],
        ..Default::default()
    }
}

pub fn linea(id: &str, producto: Uuid, unidad: Uuid, cantidad: &str) -> LineaEntrada {
    LineaEntrada {
        linea_id: id.into(),
        producto_id: producto.to_string(),
        producto_unidad_id: unidad.to_string(),
        cantidad: cantidad.into(),
        ..Default::default()
    }
}

pub fn costo(id: &str, producto: Uuid, unidad: Uuid, costo: &str) -> LineaCosto {
    LineaCosto {
        linea_id: id.into(),
        producto_id: producto.to_string(),
        producto_unidad_id: unidad.to_string(),
        cantidad: "1".into(),
        costo_unitario: costo.into(),
        descuento: None,
    }
}

#[allow(clippy::unnecessary_wraps)] // es el valor del campo
pub fn porcentaje(v: &str) -> Option<pb::DescuentoManual> {
    Some(pb::DescuentoManual {
        valor: Some(Valor::Porcentaje(v.into())),
    })
}

/// `(línea, código)` de los detalles del status.
pub fn rechazo(s: &Status) -> Vec<(String, String)> {
    #[derive(Clone, PartialEq, Message)]
    struct Estado {
        #[prost(int32, tag = "1")]
        codigo: i32,
        #[prost(string, tag = "2")]
        mensaje: String,
        #[prost(message, repeated, tag = "3")]
        detalles: Vec<Cualquiera>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct Cualquiera {
        #[prost(string, tag = "1")]
        tipo: String,
        #[prost(bytes = "vec", tag = "2")]
        valor: Vec<u8>,
    }
    let e = Estado::decode(s.details()).unwrap();
    assert_eq!(
        (e.codigo, e.mensaje.as_str()),
        (s.code().into(), s.message())
    );
    let [d] = e.detalles.as_slice() else {
        panic!("{s:?}")
    };
    assert_eq!(d.tipo, "type.googleapis.com/sv.precios.v1.DetalleRechazo");
    pb::DetalleRechazo::decode(d.valor.as_slice())
        .unwrap()
        .errores
        .into_iter()
        .map(|e| (e.linea_id, e.codigo))
        .collect()
}
