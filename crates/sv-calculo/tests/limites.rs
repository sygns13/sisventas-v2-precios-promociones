//! Casos que el esquema de los *fixtures* no admite (valores negativos,
//! desbordes) o que no tienen caso dorado.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use rust_decimal::{Decimal, dec};
use sv_calculo::{
    CodigoError::{self, *},
    Contexto, DescuentoManual, Isc, Linea, LineaCalculada, PrecioDerivado, PrecioLista,
    RedondeoDerivado, Tasa, calcular,
};
use time::{Date, Month};

fn linea() -> Linea {
    Linea {
        linea_id: "1".into(),
        producto_id: "p".into(),
        categoria_id: None,
        marca_id: None,
        cantidad: dec!(1),
        factor: dec!(1),
        precio: PrecioLista {
            lista_id: "l".into(),
            lista_version: 1,
            incluye_impuesto: false,
            valor: Some(dec!(100)),
            derivado: None,
        },
        precio_manual: None,
        descuento_manual: None,
        afectacion_igv: "10".into(),
        codigo_tasa: None,
        isc: None,
        icbper: false,
    }
}

fn una(l: Linea) -> Result<LineaCalculada, CodigoError> {
    let dia = |d| Date::from_calendar_date(2026, Month::December, d).unwrap();
    let tasas = [Tasa {
        codigo_tributo: "IGV".into(),
        nombre: "IGV 18 %".into(),
        porcentaje: dec!(18),
        vigente_desde: dia(1),
        vigente_hasta: None,
        predeterminada: true,
        version: 1,
    }];
    let ctx = Contexto {
        fecha: dia(15),
        tope_descuento_porcentaje: None,
        monto_icbper: Some(dec!(0.5)),
        tasas: &tasas,
        promociones: &[],
    };
    match calcular(&ctx, &[l]) {
        Ok(mut d) => Ok(d.lineas.remove(0)),
        Err(r) => {
            assert_eq!(r.errores.len(), 1);
            assert!(r.to_string().contains("línea 1"), "{r}");
            Err(r.errores[0].codigo)
        }
    }
}

fn con(f: impl FnOnce(&mut Linea)) -> Result<LineaCalculada, CodigoError> {
    let mut l = linea();
    f(&mut l);
    una(l)
}

#[test]
fn valores_negativos() {
    assert_eq!(con(|l| l.cantidad = dec!(-1)), Err(CantidadInvalida));
    assert_eq!(con(|l| l.factor = dec!(0)), Err(CantidadInvalida));
    assert_eq!(
        con(|l| l.precio.valor = Some(dec!(-0.01))),
        Err(PrecioInvalido)
    );
    assert_eq!(
        con(|l| l.precio_manual = Some(dec!(-1))),
        Err(PrecioInvalido)
    );
    for d in [
        DescuentoManual::Monto(dec!(-1)),
        DescuentoManual::Porcentaje(dec!(-1)),
    ] {
        assert_eq!(
            con(|l| l.descuento_manual = Some(d)),
            Err(DescuentoInvalido)
        );
    }
}

#[test]
fn desborde_es_un_error_y_no_un_panico() {
    assert_eq!(con(|l| l.precio.valor = Some(Decimal::MAX)), Err(Desborde));
    assert_eq!(
        con(|l| {
            l.precio.valor = Some(Decimal::MAX);
            l.cantidad = Decimal::MAX;
        }),
        Err(Desborde)
    );
    assert_eq!(
        con(|l| (l.cantidad, l.factor) = (Decimal::MAX, dec!(2))),
        Err(Desborde)
    );
    assert_eq!(
        con(|l| {
            l.isc = Some(Isc::PrecioPublico {
                tasa: dec!(10),
                precio_sugerido: Some(Decimal::MAX),
            });
            l.cantidad = dec!(10);
        }),
        Err(Desborde)
    );
}

#[test]
fn numeric_18_6_no_desborda() {
    let max = dec!(999999999999.999999);
    let l = con(|l| (l.precio.valor, l.cantidad) = (Some(max), max)).unwrap();
    assert_eq!(l.total.scale(), 2);
    let l = con(|l| {
        (l.precio.valor, l.cantidad) = (Some(max), max);
        l.isc = Some(Isc::PrecioPublico {
            tasa: dec!(100),
            precio_sugerido: Some(max),
        });
    })
    .unwrap();
    assert_eq!((l.base_isc, l.base_isc.scale()), (l.isc, 2));
}

#[test]
fn precio_derivado_segun_el_redondeo_de_la_lista() {
    let derivar = |redondeo| {
        con(|l| {
            l.factor = dec!(3);
            l.precio.valor = None;
            l.precio.derivado = Some(PrecioDerivado {
                valor_base: dec!(1.119),
                redondeo,
            });
        })
        .unwrap()
        .base_imponible
    };
    assert_eq!(derivar(RedondeoDerivado::Truncar2), dec!(3.35));
    assert_eq!(derivar(RedondeoDerivado::HalfUp2), dec!(3.36));
}

#[test]
fn el_precio_propio_y_el_manual_ganan_al_derivado() {
    let derivado = Some(PrecioDerivado {
        valor_base: dec!(1),
        redondeo: RedondeoDerivado::Truncar2,
    });
    let l = con(|l| l.precio.derivado = derivado).unwrap();
    assert_eq!((l.base_imponible, l.precio_manual), (dec!(100), false));
    let l = con(|l| {
        l.precio.derivado = derivado;
        l.precio_manual = Some(dec!(0));
    })
    .unwrap();
    assert_eq!((l.base_imponible, l.precio_manual), (dec!(0), true));
}

#[test]
fn unitarios_con_isc() {
    // Sin impuesto incluido: (100 + 2 × 6) × 1.18.
    let fijo = Some(Isc::MontoFijo { monto: dec!(2) });
    let l = con(|l| (l.factor, l.isc) = (dec!(6), fijo)).unwrap();
    assert_eq!(
        (l.valor_unitario, l.precio_unitario),
        (dec!(100), dec!(132.16))
    );
    // Incluido: 118 / 1.18 / 1.10.
    let l = con(|l| {
        l.precio.incluye_impuesto = true;
        l.precio.valor = Some(dec!(118));
        l.isc = Some(Isc::AlValor { tasa: dec!(10) });
    })
    .unwrap();
    assert_eq!(
        (l.valor_unitario, l.precio_unitario),
        (dec!(90.909091), dec!(118))
    );
}
