//! Condición y alcance de las promociones (design §3.4).

use rust_decimal::Decimal;

use crate::{
    modelo::{Beneficio, Linea, Promocion, Regla},
    redondeo::porcentaje,
};

/// Producto que puede recibir una promoción.
#[derive(Clone, Copy, Debug)]
pub struct Destino<'a> {
    /// Producto.
    pub producto_id: &'a str,
    /// Su categoría.
    pub categoria_id: Option<&'a str>,
    /// Su marca.
    pub marca_id: Option<&'a str>,
}

impl<'a> From<&'a Linea> for Destino<'a> {
    fn from(l: &'a Linea) -> Self {
        Self {
            producto_id: &l.producto_id,
            categoria_id: l.categoria_id.as_deref(),
            marca_id: l.marca_id.as_deref(),
        }
    }
}

/// Promociones que benefician al producto si se cumple su condición, que depende
/// del pedido.
#[must_use]
pub fn que_alcanzan<'p>(promociones: &'p [Promocion], destino: Destino<'_>) -> Vec<&'p Promocion> {
    promociones
        .iter()
        .filter(|p| alcanza(&p.regla, destino))
        .collect()
}

/// La de mayor descuento en una unidad base que cuesta `precio`, sin redondear.
/// Si empatan o no hay precio, la que vence antes y luego la más antigua (R429).
#[must_use]
pub fn la_mayor<'p>(
    promociones: &[&'p Promocion],
    precio: Option<Decimal>,
) -> Option<&'p Promocion> {
    let descuento = |p: &Promocion| {
        let precio = precio.unwrap_or_default();
        match p.beneficio {
            Beneficio::Porcentaje(v) => porcentaje(precio, v).unwrap_or_default(),
            Beneficio::MontoUnitario(v) => v,
        }
        .min(precio)
    };
    promociones.iter().copied().min_by(|a, b| {
        descuento(b)
            .cmp(&descuento(a))
            .then_with(|| (a.vigente_hasta, &a.id).cmp(&(b.vigente_hasta, &b.id)))
    })
}

/// Promociones cuya condición se cumple sobre **todo** el documento.
pub(crate) fn cumplidas<'p>(promociones: &'p [Promocion], lineas: &[Linea]) -> Vec<&'p Promocion> {
    promociones
        .iter()
        .filter(|p| condicion(&p.regla, lineas))
        .collect()
}

fn condicion(regla: &Regla, lineas: &[Linea]) -> bool {
    match regla {
        Regla::Volumen {
            producto_id,
            cantidad_minima_base,
        } => {
            let cantidad = lineas
                .iter()
                .filter(|l| l.producto_id == *producto_id)
                .fold(Decimal::ZERO, |suma, l| {
                    suma.saturating_add(l.cantidad.saturating_mul(l.factor))
                });
            cantidad >= *cantidad_minima_base
        }
        Regla::Combo {
            producto_beneficiado_id,
            requiere_productos,
            requiere_todos,
        } => {
            // "Otros" productos: el beneficiado no cuenta como requisito cumplido.
            let incluye = |id: &String| {
                id != producto_beneficiado_id && lineas.iter().any(|l| l.producto_id == *id)
            };
            if *requiere_todos {
                !requiere_productos.is_empty() && requiere_productos.iter().all(incluye)
            } else {
                requiere_productos.iter().any(incluye)
            }
        }
        Regla::Categoria { .. } | Regla::Marca { .. } | Regla::Producto { .. } => true,
    }
}

/// El producto recibe el beneficio de la promoción (si su condición se cumple).
pub(crate) fn alcanza(regla: &Regla, d: Destino<'_>) -> bool {
    let contiene =
        |ids: &[String], id: Option<&str>| id.is_some_and(|id| ids.iter().any(|i| i == id));
    match regla {
        Regla::Volumen { producto_id, .. } => producto_id == d.producto_id,
        Regla::Combo {
            producto_beneficiado_id,
            ..
        } => producto_beneficiado_id == d.producto_id,
        Regla::Categoria { categoria_ids } => contiene(categoria_ids, d.categoria_id),
        Regla::Marca { marca_ids } => contiene(marca_ids, d.marca_id),
        Regla::Producto { producto_ids } => contiene(producto_ids, Some(d.producto_id)),
    }
}

#[cfg(test)]
mod pruebas {
    use time::{Date, Month};

    use super::*;

    fn promocion(id: &str, beneficio: Beneficio, dia: u8) -> Promocion {
        Promocion {
            id: id.into(),
            version: 1,
            regla: Regla::Producto {
                producto_ids: vec!["p".into()],
            },
            beneficio,
            vigente_hasta: Date::from_calendar_date(2026, Month::December, dia)
                .unwrap_or(Date::MIN),
        }
    }

    #[test]
    fn destaca_la_de_mayor_descuento() {
        let pct = |n: i64| Beneficio::Porcentaje(n.into());
        let cinco = promocion("a", pct(5), 31);
        let ocho = promocion("b", pct(8), 31);
        let un_sol = promocion("c", Beneficio::MontoUnitario(1.into()), 30);
        let todas = [&cinco, &ocho, &un_sol];
        let mayor = |ps: &[&Promocion], precio: Option<i64>| {
            la_mayor(ps, precio.map(Decimal::from)).map(|p| p.id.clone())
        };
        // 8 % de 100 = 8; de 10 = 0.80, menos que un sol.
        assert_eq!(mayor(&todas, Some(100)).as_deref(), Some("b"));
        assert_eq!(mayor(&todas, Some(10)).as_deref(), Some("c"));
        // Sin precio, o si el descuento es el mismo: la que vence antes y luego la más antigua.
        assert_eq!(mayor(&todas, None).as_deref(), Some("c"));
        let otra = promocion("0", pct(8), 31);
        assert_eq!(mayor(&[&ocho, &otra], Some(100)).as_deref(), Some("0"));
        // Un sol no descuenta más que el precio: empata con el 100 %, que vence después.
        let gratis = promocion("0", pct(100), 31);
        let precio = Some(Decimal::new(5, 1));
        let mayor_id = la_mayor(&[&gratis, &un_sol], precio).map(|p| p.id.as_str());
        assert_eq!(mayor_id, Some("c"));
        assert_eq!(mayor(&[], Some(1)), None);
    }
}
