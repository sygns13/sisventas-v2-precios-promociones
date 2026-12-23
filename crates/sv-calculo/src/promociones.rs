//! Condición y alcance de las promociones (design §3.4).

use rust_decimal::Decimal;

use crate::modelo::{Linea, Promocion, Regla};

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

/// La línea recibe el beneficio de la promoción (si su condición se cumple).
pub(crate) fn alcanza(regla: &Regla, linea: &Linea) -> bool {
    let contiene =
        |ids: &[String], id: &Option<String>| id.as_ref().is_some_and(|i| ids.contains(i));
    match regla {
        Regla::Volumen { producto_id, .. } => *producto_id == linea.producto_id,
        Regla::Combo {
            producto_beneficiado_id,
            ..
        } => *producto_beneficiado_id == linea.producto_id,
        Regla::Categoria { categoria_ids } => contiene(categoria_ids, &linea.categoria_id),
        Regla::Marca { marca_ids } => contiene(marca_ids, &linea.marca_id),
        Regla::Producto { producto_ids } => producto_ids.contains(&linea.producto_id),
    }
}
