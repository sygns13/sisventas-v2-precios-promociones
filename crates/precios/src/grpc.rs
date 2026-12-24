//! gRPC interno `sv.precios.v1.MotorPreciosService` (design §3.1).

use std::collections::HashSet;

use prost::Message;
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::PgPool;
use sv_calculo::{DescuentoManual, Documento, LineaCalculada, Totales};
use sv_plataforma::{
    auth::{ErrorAuth, Principal, tenant_de_servicio},
    tenant::TenantId,
};
use time::{Date, Month};
use tonic::{Code, Request, Response, Status};
use tracing::Instrument as _;
use uuid::Uuid;

use crate::{
    cotizacion::{Codigo, CodigoServicio, Compra, Cotizador, Fallo, LineaPedida, Venta},
    listas::{ErrorSnapshots, decimal, solicitar_snapshots},
    metricas::Medida,
    proto::precios::{
        self as pb, CalcularImpuestosRequest, CalcularImpuestosResponse, CotizarRequest,
        CotizarResponse, SolicitarSnapshotsRequest, SolicitarSnapshotsResponse,
        motor_precios_service_server::MotorPreciosService,
    },
};

/// Líneas por documento (contrato).
const MAX_LINEAS: usize = 1000;

/// Implementación del servicio.
#[derive(Clone)]
pub struct Motor {
    pool: PgPool,
    cotizador: Cotizador,
}

impl Motor {
    /// Con el pool del rol `precios_app`.
    #[must_use]
    pub fn nuevo(pool: PgPool, cotizador: Cotizador) -> Self {
        Self { pool, cotizador }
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

fn invalido(campo: &str, motivo: &str) -> Status {
    Status::invalid_argument(format!("{campo}: {motivo}"))
}

fn uuid(campo: &str, id: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(id)
        .ok()
        .filter(|t| !t.is_nil())
        .ok_or_else(|| invalido(campo, "debe ser un UUID"))
}

fn tenant(p: &Principal, id: &str) -> Result<TenantId, Status> {
    let t = tenant_de_servicio(p, uuid("tenant_id", id)?)?;
    tracing::Span::current().record("tenant_id", t.to_string());
    Ok(t)
}

/// `AAAA-MM-DD`.
fn fecha(s: &str) -> Result<Date, Status> {
    let leer = || {
        let (anio, resto) = s.split_once('-')?;
        let (mes, dia) = resto.split_once('-')?;
        let digitos = |s: &str, n| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
        if !digitos(anio, 4) || !digitos(mes, 2) || !digitos(dia, 2) {
            return None;
        }
        let mes = Month::try_from(mes.parse::<u8>().ok()?).ok()?;
        Date::from_calendar_date(anio.parse().ok()?, mes, dia.parse().ok()?).ok()
    };
    leer().ok_or_else(|| invalido("fecha", "debe ser AAAA-MM-DD"))
}

fn importe(campo: &str, s: &str) -> Result<Decimal, Status> {
    decimal(s).ok_or_else(|| {
        invalido(
            campo,
            "debe ser un decimal ≥ 0, con hasta 12 enteros y 6 decimales",
        )
    })
}

/// Lee las líneas; `leer` recibe el prefijo de sus campos.
fn lineas<E, T>(
    entrada: Vec<E>,
    mut leer: impl FnMut(&str, E) -> Result<(LineaPedida, T), Status>,
) -> Result<Vec<(LineaPedida, T)>, Status> {
    if entrada.is_empty() || entrada.len() > MAX_LINEAS {
        let motivo = format!("debe tener de 1 a {MAX_LINEAS} líneas");
        return Err(invalido("lineas", &motivo));
    }
    let mut vistas = HashSet::with_capacity(entrada.len());
    let mut r = Vec::with_capacity(entrada.len());
    for (n, e) in entrada.into_iter().enumerate() {
        let campo = format!("lineas[{n}]");
        let l = leer(&campo, e)?;
        if l.0.linea_id.is_empty() || !vistas.insert(l.0.linea_id.clone()) {
            return Err(invalido(
                &format!("{campo}.linea_id"),
                "debe existir y no repetirse",
            ));
        }
        r.push(l);
    }
    Ok(r)
}

fn linea(
    campo: &str,
    linea_id: String,
    (producto, unidad): (&str, &str),
    cantidad: &str,
    descuento: Option<pb::DescuentoManual>,
) -> Result<LineaPedida, Status> {
    let descuento = match descuento {
        None => None,
        Some(d) => {
            let campo = format!("{campo}.descuento");
            Some(match d.valor {
                Some(pb::descuento_manual::Valor::Porcentaje(v)) => {
                    DescuentoManual::Porcentaje(importe(&campo, &v)?)
                }
                Some(pb::descuento_manual::Valor::Monto(v)) => {
                    DescuentoManual::Monto(importe(&campo, &v)?)
                }
                None => return Err(invalido(&campo, "falta el porcentaje o el monto")),
            })
        }
    };
    Ok(LineaPedida {
        linea_id,
        producto: uuid(&format!("{campo}.producto_id"), producto)?,
        unidad: uuid(&format!("{campo}.producto_unidad_id"), unidad)?,
        cantidad: decimal(cantidad)
            .filter(|c| *c > Decimal::ZERO)
            .ok_or_else(|| {
                invalido(
                    &format!("{campo}.cantidad"),
                    "debe ser un decimal > 0, con hasta 12 enteros y 6 decimales",
                )
            })?,
        descuento,
    })
}

fn venta(r: CotizarRequest) -> Result<Venta, Status> {
    #[allow(deprecated)] // un cliente anterior a roles_usuario
    let previo = r.rol_usuario;
    let mut roles = r.roles_usuario;
    if !previo.is_empty() {
        roles.push(previo);
    }
    Ok(Venta {
        establecimiento: uuid("establecimiento_id", &r.establecimiento_id)?,
        fecha: fecha(&r.fecha)?,
        lista: if r.lista_id.is_empty() {
            None
        } else {
            Some(uuid("lista_id", &r.lista_id)?)
        },
        roles,
        lineas: lineas(r.lineas, |campo, l| {
            let manual = if l.precio_manual.is_empty() {
                None
            } else {
                Some(importe(
                    &format!("{campo}.precio_manual"),
                    &l.precio_manual,
                )?)
            };
            let ids = (l.producto_id.as_str(), l.producto_unidad_id.as_str());
            Ok((
                linea(campo, l.linea_id, ids, &l.cantidad, l.descuento)?,
                manual,
            ))
        })?,
    })
}

fn compra(r: CalcularImpuestosRequest) -> Result<Compra, Status> {
    Ok(Compra {
        fecha: fecha(&r.fecha)?,
        incluye_impuesto: r.incluye_impuesto,
        lineas: lineas(r.lineas, |campo, l| {
            let costo = importe(&format!("{campo}.costo_unitario"), &l.costo_unitario)?;
            let ids = (l.producto_id.as_str(), l.producto_unidad_id.as_str());
            Ok((
                linea(campo, l.linea_id, ids, &l.cantidad, l.descuento)?,
                costo,
            ))
        })?,
    })
}

/// Con signo: OpenTelemetry guarda los enteros sin signo como texto.
fn cuenta<T>(lineas: &[T]) -> i64 {
    i64::try_from(lineas.len()).unwrap_or(i64::MAX)
}

/// Nombre de un código en el contrato: el mismo de su JSON.
fn nombre(codigo: impl Serialize) -> String {
    match serde_json::to_value(codigo) {
        Ok(serde_json::Value::String(s)) => s,
        _ => String::new(),
    }
}

fn respuesta(d: Documento) -> (Vec<pb::LineaCalculada>, pb::Totales) {
    (
        d.lineas.into_iter().map(linea_calculada).collect(),
        totales(&d.totales),
    )
}

fn linea_calculada(l: LineaCalculada) -> pb::LineaCalculada {
    pb::LineaCalculada {
        linea_id: l.linea_id,
        valor_unitario: l.valor_unitario.to_string(),
        precio_unitario: l.precio_unitario.to_string(),
        descuento: l.descuento.to_string(),
        base_imponible: l.base_imponible.to_string(),
        afectacion_igv: nombre(l.afectacion_igv),
        tasa_igv: l.tasa_igv.to_string(),
        igv: l.igv.to_string(),
        isc: l.isc.to_string(),
        icbper: l.icbper.to_string(),
        total: l.total.to_string(),
        promocion_id: l.promocion_id.unwrap_or_default(),
        origen_descuento: nombre(l.origen_descuento),
        lista_id: l.lista_id,
        lista_version: l.lista_version,
        promocion_version: l.promocion_version.unwrap_or_default(),
        precio_manual: l.precio_manual,
        sin_precio: false,
        codigo_tasa: l.codigo_tasa.unwrap_or_default(),
        tasa_version: l.tasa_version.unwrap_or_default(),
    }
}

fn totales(t: &Totales) -> pb::Totales {
    pb::Totales {
        gravado: t.gravado.to_string(),
        exonerado: t.exonerado.to_string(),
        inafecto: t.inafecto.to_string(),
        igv: t.igv.to_string(),
        isc: t.isc.to_string(),
        icbper: t.icbper.to_string(),
        descuentos: t.descuentos.to_string(),
        total: t.total.to_string(),
        afecto_isc: t.afecto_isc.to_string(),
    }
}

/// `google.rpc.Status`: el formato de los detalles de un error gRPC.
#[derive(Clone, PartialEq, Message)]
struct EstadoRpc {
    #[prost(int32, tag = "1")]
    codigo: i32,
    #[prost(string, tag = "2")]
    mensaje: String,
    #[prost(message, repeated, tag = "3")]
    detalles: Vec<Cualquiera>,
}

/// `google.protobuf.Any`.
#[derive(Clone, PartialEq, Message)]
struct Cualquiera {
    #[prost(string, tag = "1")]
    tipo: String,
    #[prost(bytes = "vec", tag = "2")]
    valor: Vec<u8>,
}

impl From<Fallo> for Status {
    fn from(f: Fallo) -> Self {
        let errores = match f {
            Fallo::Rechazo(errores) => errores,
            Fallo::Catalogo(error) => {
                tracing::warn!(%error, "Catálogo no disponible");
                return Self::unavailable("no se pudo consultar a Catálogo");
            }
            Fallo::Interno(error) => {
                tracing::error!(%error, "cálculo de un documento");
                return Self::internal("error interno");
            }
        };
        let desconocido = Codigo::Servicio(CodigoServicio::ProductoDesconocido);
        let (codigo, mensaje) = if errores.iter().any(|(_, c)| *c == desconocido) {
            (Code::NotFound, "producto no encontrado")
        } else {
            (Code::FailedPrecondition, "documento rechazado")
        };
        let detalle = pb::DetalleRechazo {
            errores: errores
                .into_iter()
                .map(|(linea_id, c)| pb::ErrorLinea {
                    linea_id,
                    codigo: nombre(c),
                })
                .collect(),
        };
        let estado = EstadoRpc {
            codigo: codigo.into(),
            mensaje: mensaje.into(),
            detalles: vec![Cualquiera {
                tipo: "type.googleapis.com/sv.precios.v1.DetalleRechazo".into(),
                valor: detalle.encode_to_vec(),
            }],
        };
        Self::with_details(codigo, mensaje, estado.encode_to_vec().into())
    }
}

#[tonic::async_trait]
impl MotorPreciosService for Motor {
    async fn cotizar(
        &self,
        req: Request<CotizarRequest>,
    ) -> Result<Response<CotizarResponse>, Status> {
        let p = autorizar(&req, "precios:cotizar")?;
        let req = req.into_inner();
        let mut medida = Medida::iniciar(req.lineas.len());
        medida.resultado = "peticion";
        let t = tenant(&p, &req.tenant_id)?;
        let v = venta(req)?;
        medida.resultado = "cancelada";
        let span = tracing::info_span!("cotizar", lineas.count = cuenta(&v.lineas));
        let r = self.cotizador.cotizar(t, v).instrument(span).await;
        medida.resultado = match &r {
            Ok(_) => "ok",
            Err(Fallo::Rechazo(_)) => "rechazo",
            Err(_) => "error",
        };
        let (lineas, totales) = respuesta(r?);
        Ok(Response::new(CotizarResponse {
            lineas,
            totales: Some(totales),
            advertencias: vec![],
        }))
    }

    async fn calcular_impuestos(
        &self,
        req: Request<CalcularImpuestosRequest>,
    ) -> Result<Response<CalcularImpuestosResponse>, Status> {
        let p = autorizar(&req, "precios:calcular-impuestos")?;
        let req = req.into_inner();
        let t = tenant(&p, &req.tenant_id)?;
        let c = compra(req)?;
        let span = tracing::info_span!("calcular_impuestos", lineas.count = cuenta(&c.lineas));
        let r = self.cotizador.impuestos(t, c).instrument(span).await;
        let (lineas, totales) = respuesta(r?);
        Ok(Response::new(CalcularImpuestosResponse {
            lineas,
            totales: Some(totales),
        }))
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    #[test]
    fn fechas_del_contrato() {
        for s in ["2026-12-15", "2024-02-29", "0001-01-01"] {
            assert_eq!(fecha(s).unwrap().to_string(), s);
        }
        for s in [
            "",
            "2026-12",
            "2026-13-01",
            "2026-02-29",
            "2026-1-01",
            "20261215",
            "2026-W50-2",
            "+026-12-15",
            "2026-12-15T00:00:00Z",
            " 2026-12-15",
        ] {
            assert!(fecha(s).is_err(), "{s}");
        }
    }
}
