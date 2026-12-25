//! Cálculo de un documento con los datos de la empresa (H-PRE-03): réplica de
//! Catálogo → precio de cada unidad → condiciones → `sv-calculo`.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::{PgPool, types::Json};
use sv_calculo::{
    CodigoError, Contexto, DescuentoManual, Documento, Isc, Linea, PrecioLista, Promocion, Regla,
    calcular,
};
use sv_plataforma::{ErrorCaja, datos::TxTenant, tenant::TenantId};
use time::{Date, OffsetDateTime};
use tokio::task::spawn_blocking;
use uuid::Uuid;

use crate::{
    condiciones::{self, CacheCondiciones, Condiciones},
    listas::{self, lista_sin_precio, resolver},
    remotos::Remotos,
    replicas::guardar_productos,
};

/// Comparaciones de ids a partir de las que el cálculo puede pasar de 1 ms y sale
/// del *executor* (PRE-NF3): 50 líneas y 5 promociones son ~1000 y tardan 34 µs.
const TRABAJO_LARGO: usize = 20_000;

/// Línea de una venta o de una compra.
#[derive(Clone, Debug)]
pub struct LineaPedida {
    /// Única en el documento.
    pub linea_id: String,
    /// Producto.
    pub producto: Uuid,
    /// Unidad de venta o de compra.
    pub unidad: Uuid,
    /// En esa unidad; > 0.
    pub cantidad: Decimal,
    /// Descuento manual, o del proveedor.
    pub descuento: Option<DescuentoManual>,
}

/// Venta por cotizar.
#[derive(Clone, Debug)]
pub struct Venta {
    /// Donde se emite. `None` = la lista predeterminada y las promociones de
    /// todos los establecimientos.
    pub establecimiento: Option<Uuid>,
    /// Fecha de emisión.
    pub fecha: Date,
    /// Lista pedida; `None` = la que corresponda (H-PRE-01).
    pub lista: Option<Uuid>,
    /// Roles del usuario, para el tope del descuento manual.
    pub roles: Vec<String>,
    /// Cada línea con su precio manual, ya autorizado por Ventas (H-PRE-04).
    pub lineas: Vec<(LineaPedida, Option<Decimal>)>,
}

/// Compra por desglosar.
#[derive(Clone, Debug)]
pub struct Compra {
    /// Fecha del documento.
    pub fecha: Date,
    /// Los costos incluyen ISC e IGV.
    pub incluye_impuesto: bool,
    /// Cada línea con su costo unitario.
    pub lineas: Vec<(LineaPedida, Decimal)>,
}

/// Motivo por el que se rechaza una línea.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum Codigo {
    /// Del cálculo.
    Motor(CodigoError),
    /// De los datos de la empresa.
    Servicio(CodigoServicio),
}

impl Codigo {
    /// Nombre en el contrato.
    #[must_use]
    pub fn nombre(self) -> String {
        nombre(self)
    }
}

/// Nombre de un código en el contrato: el mismo de su JSON.
pub(crate) fn nombre(codigo: impl Serialize) -> String {
    match serde_json::to_value(codigo) {
        Ok(serde_json::Value::String(s)) => s,
        _ => String::new(),
    }
}

/// Errores de una línea que el motor no ve.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CodigoServicio {
    /// No existe, tampoco en Catálogo.
    ProductoDesconocido,
    /// No se vende.
    ProductoInactivo,
    /// No existe, es de otro producto o está inactiva.
    UnidadInvalida,
}

/// Fallo del cálculo.
#[derive(Debug, thiserror::Error)]
pub enum Fallo {
    /// Un error por cada línea que falla, en el orden del documento (R434).
    #[error("documento rechazado: {0:?}")]
    Rechazo(Vec<(String, Codigo)>),
    /// Falta un producto en la réplica y Catálogo no responde.
    #[error("Catálogo: {0}")]
    Catalogo(ErrorCaja),
    /// Fallo propio.
    #[error("{0}")]
    Interno(ErrorCaja),
}

impl From<sqlx::Error> for Fallo {
    fn from(e: sqlx::Error) -> Self {
        Self::Interno(e.into())
    }
}

/// Calcula documentos. Clonarla comparte la caché.
#[derive(Clone)]
pub struct Cotizador {
    pub(crate) pool: PgPool,
    pub(crate) catalogo: Arc<Remotos>,
    pub(crate) condiciones: CacheCondiciones,
}

/// Producto y unidad de una línea en la réplica.
#[derive(sqlx::FromRow)]
struct Fila {
    ahora: OffsetDateTime,
    categoria_id: Option<Uuid>,
    marca_id: Option<Uuid>,
    afectacion_igv: Option<String>,
    codigo_tasa: Option<String>,
    isc: Option<Json<Isc>>,
    icbper: Option<bool>,
    /// `None`: el producto no está.
    producto_activo: Option<bool>,
    /// `None`: la unidad no está.
    producto_de_la_unidad: Option<Uuid>,
    factor: Option<Decimal>,
    unidad_activa: Option<bool>,
}

impl Fila {
    fn falta(&self) -> bool {
        self.producto_activo.is_none() || self.producto_de_la_unidad.is_none()
    }

    /// Datos para el motor, o por qué la línea no se puede calcular.
    fn linea(
        self,
        l: &LineaPedida,
        exigir_activos: bool,
        (precio, precio_manual): (PrecioLista, Option<Decimal>),
    ) -> Result<Linea, CodigoServicio> {
        let (Some(producto_activo), Some(afectacion_igv)) =
            (self.producto_activo, self.afectacion_igv)
        else {
            return Err(CodigoServicio::ProductoDesconocido);
        };
        if exigir_activos && !producto_activo {
            return Err(CodigoServicio::ProductoInactivo);
        }
        let factor = self
            .factor
            .filter(|_| self.producto_de_la_unidad == Some(l.producto))
            .filter(|_| !exigir_activos || self.unidad_activa == Some(true))
            .ok_or(CodigoServicio::UnidadInvalida)?;
        Ok(Linea {
            linea_id: l.linea_id.clone(),
            producto_id: l.producto.to_string(),
            categoria_id: self.categoria_id.map(|c| c.to_string()),
            marca_id: self.marca_id.map(|m| m.to_string()),
            cantidad: l.cantidad,
            factor,
            precio,
            precio_manual,
            descuento_manual: l.descuento,
            afectacion_igv,
            codigo_tasa: self.codigo_tasa,
            isc: self.isc.map(|i| i.0),
            icbper: self.icbper == Some(true),
        })
    }
}

/// Lo que determina los impuestos de una unidad.
#[derive(Clone, Debug, sqlx::FromRow)]
#[allow(missing_docs)]
pub struct Fiscal {
    pub factor: Decimal,
    pub afectacion_igv: String,
    pub codigo_tasa: Option<String>,
    pub isc: Option<Json<Isc>>,
}

/// Valor unitario sin impuestos y precio unitario con ISC e IGV, sin ICBPER ni
/// descuentos. `precio` está en la base de su lista.
///
/// # Errors
/// El código del motor.
pub fn unitarios(
    condiciones: &Condiciones,
    precio: PrecioLista,
    f: Fiscal,
) -> Result<(Decimal, Decimal), CodigoError> {
    let linea = Linea {
        linea_id: String::new(),
        producto_id: String::new(),
        categoria_id: None,
        marca_id: None,
        cantidad: Decimal::ONE,
        factor: f.factor,
        precio,
        precio_manual: None,
        descuento_manual: None,
        afectacion_igv: f.afectacion_igv,
        codigo_tasa: f.codigo_tasa,
        isc: f.isc.map(|i| i.0),
        icbper: false,
    };
    match calcular(&condiciones.contexto_sin_descuentos(), &[linea]) {
        Ok(d) => d
            .lineas
            .first()
            .map(|l| (l.valor_unitario, l.precio_unitario))
            .ok_or(CodigoError::SinPrecio),
        Err(r) => Err(r
            .errores
            .first()
            .map_or(CodigoError::SinPrecio, |e| e.codigo)),
    }
}

/// Otro producto del pedido, para las promociones que lo exigen. No suma ni
/// puede fallar: sin impuestos y con precio cero.
fn acompanante(producto: Uuid) -> Linea {
    Linea {
        linea_id: producto.to_string(),
        producto_id: producto.to_string(),
        categoria_id: None,
        marca_id: None,
        cantidad: Decimal::ONE,
        factor: Decimal::ONE,
        precio: sin_lista(false, None),
        precio_manual: Some(Decimal::ZERO),
        descuento_manual: None,
        afectacion_igv: "30".into(),
        codigo_tasa: None,
        isc: None,
        icbper: false,
    }
}

type Resultados = Vec<Result<Linea, (String, CodigoServicio)>>;

impl Cotizador {
    /// Con el pool del rol `precios_app` y la caché que escucha los cambios.
    #[must_use]
    pub fn nuevo(pool: PgPool, catalogo: Arc<Remotos>, condiciones: CacheCondiciones) -> Self {
        Self {
            pool,
            catalogo,
            condiciones,
        }
    }

    /// Resuelve precios, promociones y descuentos, y calcula la venta.
    ///
    /// # Errors
    /// [`Fallo`].
    pub async fn cotizar(&self, tenant: TenantId, v: Venta) -> Result<Documento, Fallo> {
        Ok(self.vender(tenant, v, &[]).await?.0)
    }

    /// Como [`Self::cotizar`], con las líneas que recibió el motor. `otros` son
    /// productos del pedido que solo cuentan para las promociones: van al final,
    /// con importe cero.
    pub(crate) async fn vender(
        &self,
        tenant: TenantId,
        v: Venta,
        otros: &[Uuid],
    ) -> Result<(Documento, Vec<Linea>), Fallo> {
        let (mut tx, filas, ahora) = self
            .replica(tenant, v.lineas.iter().map(|(l, _)| l))
            .await?;
        let unidades: Vec<Uuid> = v.lineas.iter().map(|(l, _)| l.unidad).collect();
        let consulta = listas::Consulta {
            establecimiento: v.establecimiento,
            fecha: v.fecha,
            lista: v.lista,
        };
        let precios = resolver(&mut tx, consulta, &unidades).await?;
        let sin_precio = v
            .lineas
            .iter()
            .any(|(l, manual)| manual.is_some() && !precios.contains_key(&l.unidad));
        let base = if sin_precio {
            lista_sin_precio(&mut tx, consulta).await?
        } else {
            None
        };
        // Antes de la caché, que puede necesitar otra conexión.
        tx.revertir().await?;
        let consulta = condiciones::Consulta {
            establecimiento: v.establecimiento,
            fecha: v.fecha,
            roles: &v.roles,
        };
        let condiciones = self
            .condiciones
            .consultar(tenant, consulta, ahora)
            .await
            .map_err(Fallo::Interno)?;
        let lineas = v
            .lineas
            .iter()
            .zip(filas)
            .map(|((l, manual), f)| {
                let precio = match (precios.get(&l.unidad), &base) {
                    (Some(p), _) => (p.clone(), *manual),
                    (None, Some(b)) => (b.clone(), *manual),
                    // Sin lista no se sabe si el precio manual lleva impuestos: SIN_PRECIO.
                    (None, None) => (sin_lista(false, None), None),
                };
                f.linea(l, true, precio)
                    .map_err(|c| (l.linea_id.clone(), c))
            })
            .chain(otros.iter().map(|p| Ok(acompanante(*p))))
            .collect();
        terminar(condiciones, lineas, Condiciones::contexto).await
    }

    /// Desglosa los impuestos de una compra: costos dados, sin listas,
    /// promociones ni tope. Acepta productos y unidades inactivos (R479).
    ///
    /// # Errors
    /// [`Fallo`].
    pub async fn impuestos(&self, tenant: TenantId, c: Compra) -> Result<Documento, Fallo> {
        let (tx, filas, ahora) = self
            .replica(tenant, c.lineas.iter().map(|(l, _)| l))
            .await?;
        tx.revertir().await?;
        let consulta = condiciones::Consulta {
            establecimiento: None,
            fecha: c.fecha,
            roles: &[],
        };
        let condiciones = self
            .condiciones
            .consultar(tenant, consulta, ahora)
            .await
            .map_err(Fallo::Interno)?;
        let lineas = c
            .lineas
            .iter()
            .zip(filas)
            .map(|((l, costo), f)| {
                let precio = (sin_lista(c.incluye_impuesto, Some(*costo)), None);
                f.linea(l, false, precio)
                    .map_err(|c| (l.linea_id.clone(), c))
            })
            .collect();
        let r = terminar(condiciones, lineas, Condiciones::contexto_sin_descuentos).await;
        Ok(r?.0)
    }

    /// Una fila por línea y la hora de la base. Los productos o unidades que
    /// aún no llegaron por eventos se piden a Catálogo, sin transacción abierta.
    async fn replica(
        &self,
        tenant: TenantId,
        lineas: impl Iterator<Item = &LineaPedida>,
    ) -> Result<(TxTenant, Vec<Fila>, OffsetDateTime), Fallo> {
        let (productos, unidades): (Vec<Uuid>, Vec<Uuid>) =
            lineas.map(|l| (l.producto, l.unidad)).unzip();
        let mut tx = TxTenant::iniciar(&self.pool, tenant).await?;
        let mut filas = leer(&mut tx, &productos, &unidades).await?;
        let faltan: BTreeSet<Uuid> = filas
            .iter()
            .zip(&productos)
            .filter(|(f, _)| f.falta())
            .map(|(_, p)| *p)
            .collect();
        if !faltan.is_empty() {
            tx.revertir().await?;
            let faltan: Vec<Uuid> = faltan.into_iter().collect();
            let nuevos = self
                .catalogo
                .productos(tenant, &faltan)
                .await
                .map_err(Fallo::Catalogo)?;
            tx = TxTenant::iniciar(&self.pool, tenant).await?;
            if !nuevos.is_empty() {
                guardar_productos(&mut tx, nuevos)
                    .await
                    .map_err(|e| Fallo::Interno(e.into()))?;
                tx.confirmar().await?;
                tx = TxTenant::iniciar(&self.pool, tenant).await?;
                filas = leer(&mut tx, &productos, &unidades).await?;
            }
        }
        let ahora = filas
            .first()
            .map_or_else(OffsetDateTime::now_utc, |f| f.ahora);
        Ok((tx, filas, ahora))
    }
}

/// Una fila por par, en el mismo orden. `LATERAL`: como en `listas::resolver`.
async fn leer(
    tx: &mut TxTenant,
    productos: &[Uuid],
    unidades: &[Uuid],
) -> Result<Vec<Fila>, sqlx::Error> {
    sqlx::query_as(
        "SELECT now() AS ahora, p.categoria_id, p.marca_id, p.afectacion_igv, p.codigo_tasa, p.isc, p.icbper,
                p.activo AS producto_activo, u.producto_id AS producto_de_la_unidad, u.factor,
                u.activo AS unidad_activa
           FROM unnest($1::uuid[], $2::uuid[]) WITH ORDINALITY AS e (producto, unidad, n)
           LEFT JOIN LATERAL (SELECT * FROM r_productos WHERE id = e.producto LIMIT 1) p ON true
           LEFT JOIN LATERAL (SELECT * FROM r_producto_unidades WHERE id = e.unidad LIMIT 1) u ON true
          ORDER BY e.n",
    )
    .bind(productos)
    .bind(unidades)
    .fetch_all(&mut **tx)
    .await
}

fn sin_lista(incluye_impuesto: bool, valor: Option<Decimal>) -> PrecioLista {
    PrecioLista {
        lista_id: String::new(),
        lista_version: 0,
        incluye_impuesto,
        valor,
        derivado: None,
    }
}

/// Calcula, o junta los errores del servicio con los del motor.
async fn terminar(
    condiciones: Condiciones,
    lineas: Resultados,
    contexto: impl for<'a> Fn(&'a Condiciones) -> Contexto<'a> + Send + 'static,
) -> Result<(Documento, Vec<Linea>), Fallo> {
    if es_largo(lineas.len(), contexto(&condiciones).promociones) {
        return spawn_blocking(move || evaluar(&contexto(&condiciones), lineas))
            .await
            .map_err(|e| Fallo::Interno(e.into()))?;
    }
    evaluar(&contexto(&condiciones), lineas)
}

fn evaluar(ctx: &Contexto<'_>, lineas: Resultados) -> Result<(Documento, Vec<Linea>), Fallo> {
    let orden: Vec<String> = lineas
        .iter()
        .map(|r| match r {
            Ok(l) => l.linea_id.clone(),
            Err((id, _)) => id.clone(),
        })
        .collect();
    let mut errores: HashMap<String, Codigo> = HashMap::new();
    let mut validas = Vec::with_capacity(lineas.len());
    for l in lineas {
        match l {
            Ok(l) => validas.push(l),
            Err((id, c)) => {
                errores.insert(id, Codigo::Servicio(c));
            }
        }
    }
    // Aunque ya haya errores: se informan todos juntos.
    match calcular(ctx, &validas) {
        Ok(d) if errores.is_empty() => return Ok((d, validas)),
        Ok(_) => {}
        Err(r) => errores.extend(
            r.errores
                .into_iter()
                .map(|e| (e.linea_id, Codigo::Motor(e.codigo))),
        ),
    }
    Err(Fallo::Rechazo(
        orden
            .into_iter()
            .filter_map(|id| errores.get(&id).copied().map(|c| (id, c)))
            .collect(),
    ))
}

/// El motor compara cada línea con los ids de cada promoción.
fn es_largo(lineas: usize, promociones: &[Promocion]) -> bool {
    let ids: usize = promociones
        .iter()
        .map(|p| match &p.regla {
            Regla::Volumen { .. } => 1,
            Regla::Combo {
                requiere_productos, ..
            } => requiere_productos.len().saturating_add(1),
            Regla::Categoria { categoria_ids: ids }
            | Regla::Marca { marca_ids: ids }
            | Regla::Producto { producto_ids: ids } => ids.len(),
        })
        .fold(1, usize::saturating_add);
    lineas.saturating_mul(ids) > TRABAJO_LARGO
}
