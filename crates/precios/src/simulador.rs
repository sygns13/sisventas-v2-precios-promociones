//! Simulador de precio (H-PRE-05): una línea calculada como en la venta. No
//! guarda nada. Lo usan `POST /simular` y el subgrafo.

use std::collections::HashSet;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::json;
use sv_calculo::CodigoError;
use sv_plataforma::{datos::TxTenant, tenant::TenantId};
use time::Date;
use uuid::Uuid;

use crate::{
    cotizacion::{Codigo, CodigoServicio, Cotizador, Fallo, LineaPedida, Venta},
    error::{Campos, Error},
    listas::{decimal, hoy},
    promociones::{self, Promocion},
    replicas,
};

/// Productos de [`SimulacionDatos::otros_producto_ids`] (contrato).
const MAX_OTROS: usize = 1000;

/// Qué se simula (`SimulacionDatos` del contrato).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SimulacionDatos {
    /// Producto.
    pub producto_id: Uuid,
    /// Su unidad de venta.
    pub producto_unidad_id: Uuid,
    /// En esa unidad; > 0.
    pub cantidad: String,
    /// Otros productos del pedido: solo cuentan para las promociones `COMBO`.
    #[serde(default)]
    pub otros_producto_ids: Vec<Uuid>,
    /// `None` = la lista predeterminada y las promociones de todos.
    #[serde(default)]
    pub establecimiento_id: Option<Uuid>,
    /// `None` = la que corresponda (H-PRE-01).
    #[serde(default)]
    pub lista_id: Option<Uuid>,
    /// `None` = hoy.
    #[serde(default)]
    pub fecha: Option<Date>,
}

/// Desglose de la línea. Los montos llevan 2 decimales.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Simulacion {
    /// Lista que dio el precio.
    pub lista_id: Uuid,
    /// `precio_lista` e `importe_lista` incluyen ISC e IGV.
    pub incluye_impuesto: bool,
    /// Sin ceros a la derecha.
    pub precio_lista: Decimal,
    /// Sin ceros a la derecha.
    pub cantidad: Decimal,
    /// `precio_lista` × `cantidad`.
    pub importe_lista: Decimal,
    /// La que se aplicó.
    #[serde(serialize_with = "resumen")]
    pub promocion: Option<Promocion>,
    /// Sin impuestos, ya restado del subtotal.
    pub descuento: Decimal,
    /// Sin impuestos.
    pub subtotal: Decimal,
    /// ISC.
    pub isc: Decimal,
    /// Porcentaje; 0 si no es gravado.
    pub tasa_igv: Decimal,
    /// IGV.
    pub igv: Decimal,
    /// ICBPER.
    pub icbper: Decimal,
    /// Lo que paga el cliente.
    pub total: Decimal,
}

/// La promoción y su regla, sin vigencia ni establecimientos (contrato).
#[allow(clippy::ref_option)] // la firma que pide serde
fn resumen<S: Serializer>(p: &Option<Promocion>, s: S) -> Result<S::Ok, S::Error> {
    p.as_ref()
        .map(|p| {
            json!({"id": p.id, "nombre": p.nombre, "tipo": p.tipo, "regla": p.regla, "beneficio": p.beneficio})
        })
        .serialize(s)
}

/// Calcula la línea con el motor de la venta.
///
/// # Errors
/// [`Error::Validacion`]; [`Error::NoEncontrado`] si el producto no existe;
/// [`Error::Calculo`] con el código del motor; [`Error::Catalogo`] o los de la base.
pub async fn simular(
    c: &Cotizador,
    tenant: TenantId,
    d: SimulacionDatos,
) -> Result<Simulacion, Error> {
    let mut campos = Campos::default();
    let cantidad = decimal(&d.cantidad).filter(|c| *c > Decimal::ZERO);
    if cantidad.is_none() {
        campos.agregar(
            "cantidad",
            "Debe ser un decimal > 0, con hasta 12 enteros y 6 decimales.",
        );
    }
    validar_otros(c, tenant, &d, &mut campos).await?;
    campos.terminar()?;
    let cantidad = cantidad.unwrap_or_default();
    let v = Venta {
        establecimiento: d.establecimiento_id,
        fecha: d.fecha.unwrap_or_else(hoy),
        lista: d.lista_id,
        roles: vec![],
        lineas: vec![(
            LineaPedida {
                linea_id: "simulada".into(),
                producto: d.producto_id,
                unidad: d.producto_unidad_id,
                cantidad,
                descuento: None,
            },
            None,
        )],
    };
    let (doc, lineas) = c.vender(tenant, v, &d.otros_producto_ids).await?;
    // La simulada es la primera.
    let (Some(r), Some(l)) = (doc.lineas.into_iter().next(), lineas.into_iter().next()) else {
        return Err(Error::Interno("simulación sin línea".into()));
    };
    let precio = l.precio.precio(l.factor).map_err(de_motor)?;
    let importe = l.precio.importe(l.factor, l.cantidad).map_err(de_motor)?;
    let uuid = |s: &str| Uuid::parse_str(s).map_err(|e| Error::Interno(e.into()));
    let promocion = match &r.promocion_id {
        None => None,
        Some(id) => promociones::por_ids(&c.pool, tenant, &[uuid(id)?])
            .await?
            .pop(),
    };
    Ok(Simulacion {
        lista_id: uuid(&r.lista_id)?,
        incluye_impuesto: l.precio.incluye_impuesto,
        precio_lista: precio.normalize(),
        cantidad: cantidad.normalize(),
        importe_lista: importe,
        promocion,
        descuento: r.descuento,
        subtotal: r.base_imponible,
        isc: r.isc,
        tasa_igv: r.tasa_igv,
        igv: r.igv,
        icbper: r.icbper,
        total: r.total,
    })
}

/// Deben existir, estar activos y ser otros: en una venta, uno que no se puede
/// vender no cumpliría la condición del combo.
async fn validar_otros(
    c: &Cotizador,
    tenant: TenantId,
    d: &SimulacionDatos,
    campos: &mut Campos,
) -> Result<(), Error> {
    const CAMPO: &str = "otrosProductoIds";
    let otros = &d.otros_producto_ids;
    if otros.is_empty() {
        return Ok(());
    }
    if otros.len() > MAX_OTROS {
        campos.agregar(CAMPO, format!("Hasta {MAX_OTROS} productos."));
        return Ok(());
    }
    replicas::traer_productos(&c.pool, &c.catalogo, tenant, otros.iter().copied()).await?;
    let mut tx = TxTenant::iniciar(&c.pool, tenant).await?;
    let activos: HashSet<Uuid> =
        sqlx::query_scalar("SELECT id FROM r_productos WHERE activo AND id = ANY($1)")
            .bind(otros)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .collect();
    tx.revertir().await?;
    let mut vistos = HashSet::new();
    for (n, p) in otros.iter().enumerate() {
        let campo = format!("{CAMPO}[{n}]");
        if *p == d.producto_id {
            campos.agregar(campo, "Es el producto simulado.");
        } else if !vistos.insert(p) {
            campos.agregar(campo, "Está repetido.");
        } else if !activos.contains(p) {
            campos.agregar(campo, "No existe o está inactivo.");
        }
    }
    Ok(())
}

fn de_motor(c: CodigoError) -> Error {
    de_codigo(Codigo::Motor(c))
}

fn de_codigo(c: Codigo) -> Error {
    let (campo, mensaje) = match c {
        Codigo::Servicio(CodigoServicio::ProductoDesconocido) => return Error::NoEncontrado,
        Codigo::Servicio(CodigoServicio::ProductoInactivo) => ("productoId", "Está inactivo."),
        Codigo::Servicio(CodigoServicio::UnidadInvalida) => {
            ("productoUnidadId", "No es una unidad activa del producto.")
        }
        Codigo::Motor(CodigoError::SinPrecio) => ("productoUnidadId", "No tiene precio."),
        Codigo::Motor(CodigoError::SinTasaVigente) => {
            ("productoId", "No hay una tasa de IGV vigente en esa fecha.")
        }
        Codigo::Motor(CodigoError::SinMontoIcbper) => {
            ("fecha", "No hay un monto del ICBPER vigente en esa fecha.")
        }
        Codigo::Motor(CodigoError::Desborde) => ("cantidad", "El importe es demasiado grande."),
        Codigo::Motor(_) => ("productoId", "No se puede calcular con sus impuestos."),
    };
    Error::Calculo {
        codigo: c.nombre(),
        campo,
        mensaje,
    }
}

impl From<Fallo> for Error {
    fn from(f: Fallo) -> Self {
        match f {
            Fallo::Rechazo(errores) => match errores.first() {
                Some((_, c)) => de_codigo(*c),
                None => Self::Interno("rechazo sin errores".into()),
            },
            Fallo::Catalogo(e) => Self::Catalogo(e),
            Fallo::Interno(e) => Self::Interno(e),
        }
    }
}
