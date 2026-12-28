//! Entradas y salidas del motor. En JSON (*fixtures*, simulador) los decimales
//! van como string (ADR-013).

use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use time::Date;

/// Datos comunes a todas las líneas del documento.
#[derive(Debug, Clone, Copy)]
pub struct Contexto<'a> {
    /// Fecha de emisión en America/Lima (ADR-012): resuelve la tasa vigente.
    pub fecha: Date,
    /// Tope del descuento manual según el rol; `None` = sin tope adicional (PRE-R6).
    pub tope_descuento_porcentaje: Option<Decimal>,
    /// Soles de ICBPER por unidad base vigentes en la fecha.
    pub monto_icbper: Option<Decimal>,
    /// Tasas del tenant, de cualquier vigencia.
    pub tasas: &'a [Tasa],
    /// Promociones activas en el establecimiento. Vacío si el módulo
    /// `PROMOCIONES` está apagado (ADR-014).
    pub promociones: &'a [Promocion],
}

/// Tasa de impuesto de Organización (`TasasImpuestoActualizadas`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tasa {
    /// Tributo; el motor solo usa las de `IGV`.
    pub codigo_tributo: String,
    /// Nombre estable: es el `codigoTasa` del producto (R199).
    pub nombre: String,
    /// Porcentaje (18.00).
    pub porcentaje: Decimal,
    /// Primer día de vigencia.
    pub vigente_desde: Date,
    /// Último día de vigencia, inclusive.
    pub vigente_hasta: Option<Date>,
    /// Es la que se usa si el producto no indica tasa.
    pub predeterminada: bool,
    /// Versión, para dejar constancia en el documento (PRE-R7).
    pub version: i32,
}

/// Promoción activa (H-PRE-02).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Promocion {
    /// `UUIDv7`: su orden es el de creación y desempata (H-PRE-02).
    pub id: String,
    /// Versión, para dejar constancia en el documento (PRE-R7).
    pub version: i32,
    /// A qué líneas alcanza y con qué condición.
    #[serde(flatten)]
    pub regla: Regla,
    /// Descuento que otorga.
    pub beneficio: Beneficio,
    /// Fin de la vigencia; solo se usa para desempatar.
    pub vigente_hasta: Date,
}

/// Regla de la promoción (design §3.4).
#[derive(Debug, Clone, Deserialize)]
#[serde(
    tag = "tipo",
    content = "regla",
    rename_all = "UPPERCASE",
    rename_all_fields = "camelCase"
)]
pub enum Regla {
    /// Cantidad mínima de un producto en todo el documento.
    Volumen {
        /// Producto que se cuenta y recibe el descuento.
        producto_id: String,
        /// Mínimo, en unidad base.
        cantidad_minima_base: Decimal,
    },
    /// Descuento en un producto si el documento incluye otros.
    Combo {
        /// Producto que recibe el descuento.
        producto_beneficiado_id: String,
        /// Productos que debe incluir el documento.
        requiere_productos: Vec<String>,
        /// `true`: todos; `false`: basta uno.
        requiere_todos: bool,
    },
    /// Productos de alguna de estas categorías.
    Categoria {
        /// Categorías alcanzadas.
        categoria_ids: Vec<String>,
    },
    /// Productos de alguna de estas marcas.
    Marca {
        /// Marcas alcanzadas.
        marca_ids: Vec<String>,
    },
    /// Productos concretos.
    Producto {
        /// Productos alcanzados.
        producto_ids: Vec<String>,
    },
}

/// Beneficio de una promoción.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "tipo", content = "valor", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Beneficio {
    /// Porcentaje del importe de la línea.
    Porcentaje(Decimal),
    /// Soles por unidad base, en la base de la lista (R419, R422).
    MontoUnitario(Decimal),
}

/// Línea por calcular.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Linea {
    /// Identificador de la línea en el documento de origen.
    pub linea_id: String,
    /// Producto.
    pub producto_id: String,
    /// Categoría, para las promociones por categoría.
    #[serde(default)]
    pub categoria_id: Option<String>,
    /// Marca, para las promociones por marca.
    #[serde(default)]
    pub marca_id: Option<String>,
    /// Cantidad en la unidad de venta (> 0).
    pub cantidad: Decimal,
    /// Unidades base por unidad de venta (> 0).
    pub factor: Decimal,
    /// Precio de lista resuelto por el servicio.
    pub precio: PrecioLista,
    /// Precio que reemplaza al de lista, ya autorizado y en su misma base (H-PRE-04).
    #[serde(default)]
    pub precio_manual: Option<Decimal>,
    /// Descuento manual.
    #[serde(default)]
    pub descuento_manual: Option<DescuentoManual>,
    /// Código del catálogo SUNAT 07. El motor calcula 10, 20 y 30 (R424).
    pub afectacion_igv: String,
    /// Tasa del producto; `None` = la predeterminada (R199).
    #[serde(default)]
    pub codigo_tasa: Option<String>,
    /// ISC del producto, si está afecto.
    #[serde(default)]
    pub isc: Option<Isc>,
    /// Afecto a ICBPER.
    #[serde(default)]
    pub icbper: bool,
}

/// Precio de la lista que rige la línea.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrecioLista {
    /// Lista de origen.
    pub lista_id: String,
    /// Versión de la lista, para dejar constancia (PRE-R7).
    pub lista_version: i32,
    /// El valor incluye IGV e ISC (nunca ICBPER).
    pub incluye_impuesto: bool,
    /// Precio propio de la unidad; `None` si no tiene.
    pub valor: Option<Decimal>,
    /// Derivación por factor, si la lista la permite (L2).
    #[serde(default)]
    pub derivado: Option<PrecioDerivado>,
}

/// Precio de una unidad sin precio propio: precio de la unidad base × factor.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrecioDerivado {
    /// Precio de la unidad base.
    pub valor_base: Decimal,
    /// Redondeo configurado en la lista.
    pub redondeo: RedondeoDerivado,
}

/// Redondeo del precio derivado (`redondeo_derivado`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum RedondeoDerivado {
    /// Trunca a 2 decimales, como el legado (candidato 25).
    #[serde(rename = "TRUNCAR_2")]
    Truncar2,
    /// HALF_UP a 2 decimales.
    #[serde(rename = "HALF_UP_2")]
    HalfUp2,
}

/// Descuento manual de la línea (L3).
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "tipo", content = "valor", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DescuentoManual {
    /// Porcentaje del importe de la línea.
    Porcentaje(Decimal),
    /// Soles por línea, en la base de la lista (R419).
    Monto(Decimal),
}

/// ISC según el sistema de cálculo (catálogo SUNAT 08, R322).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "sistema")]
pub enum Isc {
    /// 01: porcentaje sobre el valor de venta.
    #[serde(rename = "01")]
    AlValor {
        /// Porcentaje.
        tasa: Decimal,
    },
    /// 02: monto fijo.
    #[serde(rename = "02")]
    MontoFijo {
        /// Soles por unidad base.
        monto: Decimal,
    },
    /// 03: porcentaje sobre el precio de venta al público sugerido, sin su IGV
    /// (TUO de la Ley del IGV e ISC, arts. 56 c y 59; R511).
    #[serde(rename = "03", rename_all = "camelCase")]
    PrecioPublico {
        /// Porcentaje.
        tasa: Decimal,
        /// Soles por unidad base, con ISC e IGV (R506). Los productos
        /// registrados antes de `04` T10 pueden no tenerlo (R507).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        precio_sugerido: Option<Decimal>,
    },
}

impl Isc {
    /// Sistema de cálculo.
    #[must_use]
    pub const fn sistema(&self) -> SistemaIsc {
        match self {
            Self::AlValor { .. } => SistemaIsc::AlValor,
            Self::MontoFijo { .. } => SistemaIsc::MontoFijo,
            Self::PrecioPublico { .. } => SistemaIsc::PrecioPublico,
        }
    }

    /// Porcentaje; `None` en el 02, que es un monto fijo.
    #[must_use]
    pub const fn tasa(&self) -> Option<Decimal> {
        match self {
            Self::AlValor { tasa } | Self::PrecioPublico { tasa, .. } => Some(*tasa),
            Self::MontoFijo { .. } => None,
        }
    }
}

/// Sistemas de cálculo del ISC (catálogo SUNAT 08).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum SistemaIsc {
    /// 01: al valor.
    #[serde(rename = "01")]
    AlValor,
    /// 02: monto fijo.
    #[serde(rename = "02")]
    MontoFijo,
    /// 03: según el precio de venta al público.
    #[serde(rename = "03")]
    PrecioPublico,
}

/// Afectaciones que calcula el motor (R424).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum AfectacionIgv {
    /// 10: gravado, operación onerosa.
    #[serde(rename = "10")]
    Gravado,
    /// 20: exonerado, operación onerosa.
    #[serde(rename = "20")]
    Exonerado,
    /// 30: inafecto, operación onerosa.
    #[serde(rename = "30")]
    Inafecto,
}

/// De dónde sale el descuento aplicado.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum OrigenDescuento {
    /// Una promoción.
    Promocion,
    /// El descuento manual.
    Manual,
    /// Sin descuento.
    Ninguno,
}

/// Documento calculado.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Documento {
    /// Líneas, en el orden de entrada.
    pub lineas: Vec<LineaCalculada>,
    /// Suma de las líneas.
    pub totales: Totales,
}

/// Línea calculada. Montos con 2 decimales y unitarios con 6.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LineaCalculada {
    /// Identificador recibido.
    pub linea_id: String,
    /// Unitario sin impuestos, antes del descuento.
    pub valor_unitario: Decimal,
    /// Unitario con ISC e IGV y sin ICBPER, antes del descuento.
    pub precio_unitario: Decimal,
    /// Descuento sin impuestos, ya restado de la base.
    pub descuento: Decimal,
    /// Origen del descuento.
    pub origen_descuento: OrigenDescuento,
    /// Promoción aplicada.
    pub promocion_id: Option<String>,
    /// Versión de la promoción aplicada.
    pub promocion_version: Option<i32>,
    /// Valor de venta de la línea, sin ISC ni IGV.
    pub base_imponible: Decimal,
    /// Afectación del IGV.
    pub afectacion_igv: AfectacionIgv,
    /// Tasa aplicada; `None` si no es gravada.
    pub codigo_tasa: Option<String>,
    /// Versión de la tasa aplicada.
    pub tasa_version: Option<i32>,
    /// Porcentaje aplicado; 0.00 si no es gravada.
    pub tasa_igv: Decimal,
    /// IGV.
    pub igv: Decimal,
    /// ISC.
    pub isc: Decimal,
    /// Monto base del ISC: la base imponible (01 y 02) o el precio sugerido sin
    /// IGV × unidades base (03); 0.00 sin ISC (R516).
    pub base_isc: Decimal,
    /// Sistema aplicado; `None` sin ISC. Con la tasa, es la constancia que
    /// Ventas guarda para el XML (R519).
    pub sistema_isc: Option<SistemaIsc>,
    /// Porcentaje aplicado, tal como llega; `None` sin ISC y en el 02.
    pub tasa_isc: Option<Decimal>,
    /// ICBPER.
    pub icbper: Decimal,
    /// Base + ISC + IGV + ICBPER.
    pub total: Decimal,
    /// Lista usada.
    pub lista_id: String,
    /// Versión de la lista usada.
    pub lista_version: i32,
    /// La línea usa un precio manual.
    pub precio_manual: bool,
}

/// Totales del documento (L7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Totales {
    /// Bases gravadas.
    pub gravado: Decimal,
    /// Bases exoneradas.
    pub exonerado: Decimal,
    /// Bases inafectas.
    pub inafecto: Decimal,
    /// Suma de `base_isc` (corrige IGV-12; R516). No suma al total.
    pub afecto_isc: Decimal,
    /// IGV.
    pub igv: Decimal,
    /// ISC.
    pub isc: Decimal,
    /// ICBPER.
    pub icbper: Decimal,
    /// Descuentos sin impuestos, ya restados de las bases.
    pub descuentos: Decimal,
    /// Total por cobrar.
    pub total: Decimal,
}

/// El documento se rechaza completo; un error por cada línea que falla.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Rechazo {
    /// Errores, en el orden de las líneas.
    pub errores: Vec<ErrorLinea>,
}

/// Error de una línea.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorLinea {
    /// Identificador recibido.
    pub linea_id: String,
    /// Motivo.
    pub codigo: CodigoError,
}

/// Motivo del rechazo de una línea.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CodigoError {
    /// Cantidad o factor ≤ 0.
    CantidadInvalida,
    /// La unidad no tiene precio propio, derivado ni manual.
    SinPrecio,
    /// Precio negativo.
    PrecioInvalido,
    /// Afectación distinta de 10, 20 y 30 (R424).
    AfectacionNoSoportada,
    /// No hay tasa de IGV vigente en la fecha (R425).
    SinTasaVigente,
    /// ISC por precio de venta al público sin precio sugerido (R515).
    SinPrecioSugerido,
    /// El ISC de los sistemas 02 o 03 es mayor que el valor de la línea: la
    /// base sería negativa.
    IscSuperaValor,
    /// Línea afecta a ICBPER sin monto vigente.
    SinMontoIcbper,
    /// Descuento manual negativo.
    DescuentoInvalido,
    /// Descuento manual mayor al 100 % o al importe de la línea (PRE-R6, R426).
    DescuentoSuperaLinea,
    /// Descuento manual mayor al tope del rol (PRE-R6).
    DescuentoSuperaTope,
    /// Los importes exceden la capacidad de `Decimal`.
    Desborde,
}

impl fmt::Display for Rechazo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("documento rechazado")?;
        for e in &self.errores {
            write!(f, "; línea {}: {:?}", e.linea_id, e.codigo)?;
        }
        Ok(())
    }
}

impl std::error::Error for Rechazo {}
