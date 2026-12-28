//! Cálculo de las líneas y del documento (design §4).

use rust_decimal::Decimal;
use time::Date;

use crate::{
    modelo::{
        AfectacionIgv, Beneficio, CodigoError, Contexto, DescuentoManual, Documento, ErrorLinea,
        Isc, Linea, LineaCalculada, OrigenDescuento, PrecioLista, Promocion, Rechazo,
        RedondeoDerivado, Tasa, Totales,
    },
    promociones::{Destino, alcanza, cumplidas},
    redondeo::{
        Res, entre, factor_sin_igv, mas, menos, monto, por, porcentaje, truncado, unitario,
    },
};

/// Tributo de las tasas que usa el motor.
const IGV: &str = "IGV";

/// Calcula el documento completo.
///
/// # Errors
/// [`Rechazo`] con un código por cada línea que falla. No hay resultados
/// parciales: una línea con error rechaza el documento.
pub fn calcular(ctx: &Contexto<'_>, lineas: &[Linea]) -> Result<Documento, Rechazo> {
    let promociones = cumplidas(ctx.promociones, lineas);
    let mut calculadas = Vec::with_capacity(lineas.len());
    let mut errores = vec![];
    for l in lineas {
        match linea(ctx, &promociones, l) {
            Ok(c) => calculadas.push(c),
            Err(codigo) => errores.push(ErrorLinea {
                linea_id: l.linea_id.clone(),
                codigo,
            }),
        }
    }
    if !errores.is_empty() {
        return Err(Rechazo { errores });
    }
    match totales(lineas, &calculadas) {
        Ok(totales) => Ok(Documento {
            lineas: calculadas,
            totales,
        }),
        Err((linea_id, codigo)) => Err(Rechazo {
            errores: vec![ErrorLinea { linea_id, codigo }],
        }),
    }
}

fn linea(ctx: &Contexto<'_>, promociones: &[&Promocion], l: &Linea) -> Res<LineaCalculada> {
    if l.cantidad <= Decimal::ZERO || l.factor <= Decimal::ZERO {
        return Err(CodigoError::CantidadInvalida);
    }
    let precio = precio(l)?;
    let afectacion = match l.afectacion_igv.as_str() {
        "10" => AfectacionIgv::Gravado,
        "20" => AfectacionIgv::Exonerado,
        "30" => AfectacionIgv::Inafecto,
        _ => return Err(CodigoError::AfectacionNoSoportada),
    };
    let tasa = match afectacion {
        AfectacionIgv::Gravado => Some(tasa_vigente(ctx, l.codigo_tasa.as_deref())?),
        AfectacionIgv::Exonerado | AfectacionIgv::Inafecto => None,
    };
    let unidades_base = por(l.cantidad, l.factor)?;
    let impuestos = Impuestos::nuevo(ctx, l, tasa, unidades_base)?;

    let bruto = por(precio, l.cantidad)?;
    let descuento = mayor_descuento(ctx, promociones, l, bruto, unidades_base)?;
    let d = impuestos.desglosar(monto(menos(bruto, descuento.importe)?))?;
    let sin_descuento = impuestos.desglosar(monto(bruto))?;

    let icbper = if l.icbper {
        let por_bolsa = ctx.monto_icbper.ok_or(CodigoError::SinMontoIcbper)?;
        monto(por(por_bolsa, unidades_base)?)
    } else {
        monto(Decimal::ZERO)
    };
    let (valor_unitario, precio_unitario) = impuestos.unitarios(precio, l.factor)?;

    Ok(LineaCalculada {
        linea_id: l.linea_id.clone(),
        valor_unitario,
        precio_unitario,
        descuento: menos(sin_descuento.base, d.base)?,
        origen_descuento: descuento.origen,
        promocion_id: descuento.promocion.map(|p| p.id.clone()),
        promocion_version: descuento.promocion.map(|p| p.version),
        base_imponible: d.base,
        afectacion_igv: afectacion,
        codigo_tasa: tasa.map(|t| t.nombre.clone()),
        tasa_version: tasa.map(|t| t.version),
        tasa_igv: monto(tasa.map_or(Decimal::ZERO, |t| t.porcentaje)),
        igv: d.igv,
        isc: d.isc,
        base_isc: match (l.isc, &impuestos.isc) {
            (None, _) => monto(Decimal::ZERO),
            (
                Some(_),
                IscLinea::Fijo {
                    base: Some(base), ..
                },
            ) => *base,
            (Some(_), _) => d.base,
        },
        sistema_isc: l.isc.map(|i| i.sistema()),
        tasa_isc: l.isc.and_then(|i| i.tasa()),
        icbper,
        total: mas(mas(mas(d.base, d.isc)?, d.igv)?, icbper)?,
        lista_id: l.precio.lista_id.clone(),
        lista_version: l.precio.lista_version,
        precio_manual: l.precio_manual.is_some(),
    })
}

impl PrecioLista {
    /// Precio de la unidad en la base de la lista: el propio o el derivado de
    /// la unidad base por `factor` (L2).
    ///
    /// # Errors
    /// [`CodigoError::SinPrecio`] o [`CodigoError::Desborde`].
    pub fn precio(&self, factor: Decimal) -> Result<Decimal, CodigoError> {
        match (self.valor, &self.derivado) {
            (Some(v), _) => Ok(v),
            (None, Some(d)) => {
                let v = por(d.valor_base, factor)?;
                Ok(match d.redondeo {
                    RedondeoDerivado::Truncar2 => truncado(v),
                    RedondeoDerivado::HalfUp2 => monto(v),
                })
            }
            (None, None) => Err(CodigoError::SinPrecio),
        }
    }

    /// Precio × cantidad a 2 decimales, en la base de la lista y sin descuento.
    ///
    /// # Errors
    /// Los de [`Self::precio`].
    pub fn importe(&self, factor: Decimal, cantidad: Decimal) -> Result<Decimal, CodigoError> {
        Ok(monto(por(self.precio(factor)?, cantidad)?))
    }
}

/// Paso 1: el precio manual o el de la lista.
fn precio(l: &Linea) -> Res<Decimal> {
    let precio = match l.precio_manual {
        Some(v) => v,
        None => l.precio.precio(l.factor)?,
    };
    if precio < Decimal::ZERO {
        return Err(CodigoError::PrecioInvalido);
    }
    Ok(precio)
}

/// Tasa de IGV del producto o la predeterminada, vigente en la fecha (R199,
/// R425). Organización garantiza que hay a lo sumo una.
fn tasa_vigente<'a>(ctx: &Contexto<'a>, codigo: Option<&str>) -> Res<&'a Tasa> {
    let rige = |t: &Tasa, fecha: Date| {
        t.vigente_desde <= fecha && t.vigente_hasta.is_none_or(|h| fecha <= h)
    };
    ctx.tasas
        .iter()
        .filter(|t| t.codigo_tributo == IGV && rige(t, ctx.fecha))
        .find(|t| codigo.map_or(t.predeterminada, |c| t.nombre == c))
        .ok_or(CodigoError::SinTasaVigente)
}

/// Descuento elegido, en la base de la lista.
struct Descuento<'p> {
    importe: Decimal,
    origen: OrigenDescuento,
    promocion: Option<&'p Promocion>,
}

/// Paso 3: el mayor entre las promociones y el descuento manual; no se
/// acumulan (PRE-R4). Empates: promoción antes que manual; entre promociones,
/// la que vence antes y luego la más antigua (H-PRE-02).
fn mayor_descuento<'p>(
    ctx: &Contexto<'_>,
    promociones: &[&'p Promocion],
    l: &Linea,
    bruto: Decimal,
    unidades_base: Decimal,
) -> Res<Descuento<'p>> {
    let mut mejor = Descuento {
        importe: Decimal::ZERO,
        origen: OrigenDescuento::Ninguno,
        promocion: None,
    };
    for p in promociones
        .iter()
        .filter(|p| alcanza(&p.regla, Destino::from(l)))
    {
        let importe = match p.beneficio {
            Beneficio::Porcentaje(v) => porcentaje(bruto, v)?,
            Beneficio::MontoUnitario(v) => por(v, unidades_base)?,
        };
        // PRE-R5: la promoción se recorta al importe de la línea.
        let importe = monto(importe).min(bruto);
        let gana = match mejor.promocion {
            None => importe > Decimal::ZERO,
            Some(m) => {
                importe > mejor.importe
                    || (importe == mejor.importe
                        && (p.vigente_hasta, &p.id) < (m.vigente_hasta, &m.id))
            }
        };
        if gana {
            mejor = Descuento {
                importe,
                origen: OrigenDescuento::Promocion,
                promocion: Some(p),
            };
        }
    }
    if let Some(d) = l.descuento_manual {
        // Se valida siempre, aunque gane la promoción (H-PRE-04).
        let importe = descuento_manual(d, ctx.tope_descuento_porcentaje, bruto)?;
        if importe > mejor.importe {
            mejor = Descuento {
                importe,
                origen: OrigenDescuento::Manual,
                promocion: None,
            };
        }
    }
    Ok(mejor)
}

/// Importe del descuento manual, validado contra la línea y el tope (PRE-R6).
fn descuento_manual(d: DescuentoManual, tope: Option<Decimal>, bruto: Decimal) -> Res<Decimal> {
    let (valor, maximo) = match d {
        DescuentoManual::Porcentaje(v) => (v, Decimal::ONE_HUNDRED),
        DescuentoManual::Monto(v) => (v, monto(bruto)),
    };
    if valor < Decimal::ZERO {
        return Err(CodigoError::DescuentoInvalido);
    }
    if valor > maximo {
        return Err(CodigoError::DescuentoSuperaLinea);
    }
    if let Some(tope) = tope {
        let maximo = match d {
            DescuentoManual::Porcentaje(_) => tope,
            DescuentoManual::Monto(_) => monto(porcentaje(bruto, tope)?),
        };
        if valor > maximo {
            return Err(CodigoError::DescuentoSuperaTope);
        }
    }
    let importe = match d {
        DescuentoManual::Porcentaje(v) => porcentaje(bruto, v)?,
        DescuentoManual::Monto(v) => v,
    };
    Ok(monto(importe).min(bruto))
}

/// Base, ISC e IGV de un importe.
struct Desglose {
    base: Decimal,
    isc: Decimal,
    igv: Decimal,
}

/// Paso 4: reglas de impuestos de la línea.
struct Impuestos {
    incluidos: bool,
    /// 1 + tasa de IGV (1 si no es gravada).
    factor_igv: Decimal,
    tasa_igv: Decimal,
    isc: IscLinea,
}

enum IscLinea {
    /// Porcentaje sobre el valor; 0 si no está afecta.
    Porcentual(Decimal),
    /// No depende del precio cobrado: sistemas 02 y 03.
    Fijo {
        por_unidad_base: Decimal,
        /// Redondeado, de toda la línea.
        importe: Decimal,
        /// Monto base, solo en el 03; en el 02 es la base imponible (R516).
        base: Option<Decimal>,
    },
}

impl Impuestos {
    fn nuevo(
        ctx: &Contexto<'_>,
        l: &Linea,
        tasa: Option<&Tasa>,
        unidades_base: Decimal,
    ) -> Res<Self> {
        let tasa_igv = tasa.map_or(Decimal::ZERO, |t| t.porcentaje);
        let isc = match l.isc {
            None => IscLinea::Porcentual(Decimal::ZERO),
            Some(Isc::AlValor { tasa }) => IscLinea::Porcentual(tasa),
            Some(Isc::MontoFijo { monto: m }) => IscLinea::Fijo {
                por_unidad_base: m,
                importe: monto(por(m, unidades_base)?),
                base: None,
            },
            Some(Isc::PrecioPublico {
                tasa: p,
                precio_sugerido,
            }) => {
                let sugerido = precio_sugerido.ok_or(CodigoError::SinPrecioSugerido)?;
                // El precio sugerido incluye IGV por ley, aunque la línea no lo pague (R513).
                let igv = match tasa {
                    Some(t) => t,
                    None => tasa_vigente(ctx, None)?,
                };
                let factor = factor_sin_igv(entre(Decimal::ONE, uno_mas(igv.porcentaje)?)?);
                let sin_igv = por(sugerido, factor)?;
                // Primero la base y luego la tasa: SUNAT compara base × tasa (R512).
                let base = monto(por(sin_igv, unidades_base)?);
                IscLinea::Fijo {
                    por_unidad_base: porcentaje(sin_igv, p)?,
                    importe: monto(porcentaje(base, p)?),
                    base: Some(base),
                }
            }
        };
        Ok(Self {
            incluidos: l.precio.incluye_impuesto,
            factor_igv: uno_mas(tasa_igv)?,
            tasa_igv,
            isc,
        })
    }

    /// Separa el importe (en la base de la lista, ya redondeado). En listas con
    /// impuesto se extraen por diferencia, así el total es el precio (R418).
    fn desglosar(&self, importe: Decimal) -> Res<Desglose> {
        let d = if self.incluidos {
            // El IGV grava el valor de venta más el ISC.
            let valor_con_isc = monto(entre(importe, self.factor_igv)?);
            let base = match self.isc {
                IscLinea::Porcentual(p) => monto(entre(valor_con_isc, uno_mas(p)?)?),
                IscLinea::Fijo { importe, .. } => menos(valor_con_isc, importe)?,
            };
            Desglose {
                base,
                isc: menos(valor_con_isc, base)?,
                igv: menos(importe, valor_con_isc)?,
            }
        } else {
            let isc = match self.isc {
                IscLinea::Porcentual(p) => monto(porcentaje(importe, p)?),
                IscLinea::Fijo { importe, .. } => importe,
            };
            Desglose {
                base: importe,
                isc,
                igv: monto(porcentaje(mas(importe, isc)?, self.tasa_igv)?),
            }
        };
        if d.base < Decimal::ZERO {
            return Err(CodigoError::IscSuperaValor);
        }
        Ok(d)
    }

    /// Valor unitario sin impuestos y precio unitario con ISC e IGV.
    fn unitarios(&self, precio: Decimal, factor: Decimal) -> Res<(Decimal, Decimal)> {
        let (valor, con_impuesto) = if self.incluidos {
            let valor_con_isc = entre(precio, self.factor_igv)?;
            let valor = match self.isc {
                IscLinea::Porcentual(p) => entre(valor_con_isc, uno_mas(p)?)?,
                // El redondeo del ISC de la línea puede dejar un residuo negativo.
                IscLinea::Fijo {
                    por_unidad_base, ..
                } => menos(valor_con_isc, por(por_unidad_base, factor)?)?.max(Decimal::ZERO),
            };
            (valor, precio)
        } else {
            let valor_con_isc = match self.isc {
                IscLinea::Porcentual(p) => por(precio, uno_mas(p)?)?,
                IscLinea::Fijo {
                    por_unidad_base, ..
                } => mas(precio, por(por_unidad_base, factor)?)?,
            };
            (precio, por(valor_con_isc, self.factor_igv)?)
        };
        Ok((unitario(valor), unitario(con_impuesto)))
    }
}

/// 1 + porcentaje/100.
fn uno_mas(porcentaje: Decimal) -> Res<Decimal> {
    mas(Decimal::ONE, entre(porcentaje, Decimal::ONE_HUNDRED)?)
}

/// Paso 5: los totales son la suma de las líneas (L4, L7). Un desborde se
/// atribuye a la línea que lo provoca.
fn totales(
    lineas: &[Linea],
    calculadas: &[LineaCalculada],
) -> Result<Totales, (String, CodigoError)> {
    let cero = monto(Decimal::ZERO);
    let mut t = Totales {
        gravado: cero,
        exonerado: cero,
        inafecto: cero,
        afecto_isc: cero,
        igv: cero,
        isc: cero,
        icbper: cero,
        descuentos: cero,
        total: cero,
    };
    for (l, c) in lineas.iter().zip(calculadas) {
        sumar(&mut t, c).map_err(|e| (l.linea_id.clone(), e))?;
    }
    Ok(t)
}

fn sumar(t: &mut Totales, c: &LineaCalculada) -> Res<()> {
    let por_afectacion = match c.afectacion_igv {
        AfectacionIgv::Gravado => &mut t.gravado,
        AfectacionIgv::Exonerado => &mut t.exonerado,
        AfectacionIgv::Inafecto => &mut t.inafecto,
    };
    *por_afectacion = mas(*por_afectacion, c.base_imponible)?;
    t.afecto_isc = mas(t.afecto_isc, c.base_isc)?;
    t.igv = mas(t.igv, c.igv)?;
    t.isc = mas(t.isc, c.isc)?;
    t.icbper = mas(t.icbper, c.icbper)?;
    t.descuentos = mas(t.descuentos, c.descuento)?;
    t.total = mas(t.total, c.total)?;
    Ok(())
}
