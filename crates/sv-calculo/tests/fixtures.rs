//! Casos dorados de `contratos/fixtures/calculo` (ADR-013), en su copia
//! versionada `contratos/fixtures/calculo` de este repo (R427).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::{fs, path::Path};

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use sv_calculo::{Contexto, Linea, Promocion, Tasa, calcular};
use time::Date;

#[derive(Deserialize)]
struct Caso {
    nombre: String,
    entrada: Entrada,
    esperado: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entrada {
    fecha: Date,
    tope_descuento_porcentaje: Option<Decimal>,
    monto_icbper: Option<Decimal>,
    tasas: Vec<Tasa>,
    promociones: Vec<Promocion>,
    lineas: Vec<Linea>,
}

fn casos() -> Vec<Caso> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contratos/fixtures/calculo");
    let mut rutas: Vec<_> = fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|e| e.unwrap().path())
        .filter(|r| r.extension().is_some_and(|x| x == "json"))
        .collect();
    rutas.sort();
    rutas
        .iter()
        .map(|r| {
            serde_json::from_str(&fs::read_to_string(r).unwrap())
                .unwrap_or_else(|e| panic!("{}: {e}", r.display()))
        })
        .collect()
}

/// Compara la salida serializada completa: importes, escala y constancias.
#[test]
fn casos_dorados() {
    let casos = casos();
    assert!(casos.len() >= 35, "solo hay {} casos", casos.len());
    let mut fallas = vec![];
    for Caso {
        nombre,
        entrada: e,
        esperado,
    } in &casos
    {
        let ctx = Contexto {
            fecha: e.fecha,
            tope_descuento_porcentaje: e.tope_descuento_porcentaje,
            monto_icbper: e.monto_icbper,
            tasas: &e.tasas,
            promociones: &e.promociones,
        };
        let real = match calcular(&ctx, &e.lineas) {
            Ok(d) => serde_json::to_value(d),
            Err(r) => serde_json::to_value(r),
        }
        .unwrap();
        if real != *esperado {
            fallas.push(format!(
                "✗ {nombre}\n  esperado: {esperado}\n  real:     {real}"
            ));
        }
    }
    assert!(
        fallas.is_empty(),
        "{} de {} casos fallan\n{}",
        fallas.len(),
        casos.len(),
        fallas.join("\n")
    );
}
