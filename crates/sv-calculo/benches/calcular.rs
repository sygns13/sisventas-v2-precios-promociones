//! Base de PRE-NF1: solo el motor, 50 líneas y 5 promociones activas. El
//! servicio completo (`Cotizar`, p95 < 20 ms) se mide en T7.

#![allow(missing_docs, clippy::unwrap_used)]

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use rust_decimal::{Decimal, dec};
use sv_calculo::{
    Beneficio, Contexto, DescuentoManual, Isc, Linea, PrecioLista, Promocion, Regla, Tasa, calcular,
};
use time::{Date, Month};

/// Los ids tienen el largo de un UUID, como en producción.
fn id(tipo: &str, n: usize) -> String {
    format!("01938f00-0000-7000-8000-{tipo:0>4}{n:08}")
}

fn lineas() -> Vec<Linea> {
    (0..50)
        .map(|i| Linea {
            linea_id: id("a", i),
            producto_id: id("b", i),
            categoria_id: Some(id("c", i % 8)),
            marca_id: Some(id("d", i % 12)),
            cantidad: Decimal::new(1_500 + i as i64, 3),
            factor: dec!(12),
            precio: PrecioLista {
                lista_id: id("e", 1),
                lista_version: 7,
                incluye_impuesto: i % 2 == 0,
                valor: Some(Decimal::new(12_345_678 + i as i64, 6)),
                derivado: None,
            },
            precio_manual: None,
            descuento_manual: (i % 5 == 0).then_some(DescuentoManual::Porcentaje(dec!(3))),
            afectacion_igv: if i % 7 == 0 { "20" } else { "10" }.into(),
            codigo_tasa: None,
            isc: (i % 10 == 1).then_some(Isc::AlValor { tasa: dec!(10) }),
            icbper: i % 10 == 2,
        })
        .collect()
}

fn promociones(vence: Date) -> Vec<Promocion> {
    let reglas = [
        Regla::Volumen {
            producto_id: id("b", 3),
            cantidad_minima_base: dec!(10),
        },
        Regla::Combo {
            producto_beneficiado_id: id("b", 4),
            requiere_productos: vec![id("b", 48), id("b", 49)],
            requiere_todos: true,
        },
        Regla::Categoria {
            categoria_ids: vec![id("c", 1), id("c", 2)],
        },
        Regla::Marca {
            marca_ids: vec![id("d", 5)],
        },
        Regla::Producto {
            producto_ids: (10..20).map(|n| id("b", n)).collect(),
        },
    ];
    reglas
        .into_iter()
        .enumerate()
        .map(|(i, regla)| Promocion {
            id: id("f", i),
            version: 1,
            regla,
            beneficio: Beneficio::Porcentaje(Decimal::from(5 + i as i64)),
            vigente_hasta: vence,
        })
        .collect()
}

fn calcular_50_lineas(c: &mut Criterion) {
    let dia = |d| Date::from_calendar_date(2026, Month::December, d).unwrap();
    let tasas = [Tasa {
        codigo_tributo: "IGV".into(),
        nombre: "IGV 18 %".into(),
        porcentaje: dec!(18.00),
        vigente_desde: dia(1),
        vigente_hasta: None,
        predeterminada: true,
        version: 1,
    }];
    let (lineas, promociones) = (lineas(), promociones(dia(31)));
    let ctx = Contexto {
        fecha: dia(15),
        tope_descuento_porcentaje: Some(dec!(10)),
        monto_icbper: Some(dec!(0.50)),
        tasas: &tasas,
        promociones: &promociones,
    };
    calcular(&ctx, &lineas).unwrap();
    c.bench_function("calcular/50_lineas_5_promociones", |b| {
        b.iter(|| calcular(black_box(&ctx), black_box(&lineas)));
    });
}

criterion_group!(benches, calcular_50_lineas);
criterion_main!(benches);
