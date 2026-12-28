//! Propiedades de PRE-NF2 con documentos aleatorios válidos.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use proptest::{prelude::*, sample::select};
use rust_decimal::{Decimal, RoundingStrategy::MidpointAwayFromZero, dec};
use sv_calculo::{
    AfectacionIgv, Beneficio, Contexto, DescuentoManual, Documento, Isc, Linea, OrigenDescuento,
    PrecioLista, Promocion, Regla, SistemaIsc, Tasa, calcular,
};
use time::{Date, Month};

const CASOS: u32 = 10_000;

#[derive(Debug, Clone)]
struct Doc {
    tasas: Vec<Tasa>,
    promociones: Vec<Promocion>,
    lineas: Vec<Linea>,
}

impl Doc {
    fn calcular_con(&self, promociones: &[Promocion], lineas: &[Linea]) -> Documento {
        let ctx = Contexto {
            fecha: fecha(15),
            tope_descuento_porcentaje: None,
            monto_icbper: Some(dec!(0.50)),
            tasas: &self.tasas,
            promociones,
        };
        calcular(&ctx, lineas).expect("los documentos generados son válidos")
    }

    fn calcular(&self) -> Documento {
        self.calcular_con(&self.promociones, &self.lineas)
    }
}

fn fecha(dia: u8) -> Date {
    Date::from_calendar_date(2026, Month::December, dia).unwrap()
}

fn tasa(nombre: &str, porcentaje: Decimal, predeterminada: bool) -> Tasa {
    Tasa {
        codigo_tributo: "IGV".into(),
        nombre: nombre.into(),
        porcentaje,
        vigente_desde: fecha(1),
        vigente_hasta: None,
        predeterminada,
        version: 1,
    }
}

/// Decimal en (0, max] con hasta 6 decimales.
fn decimal(max: i64) -> impl Strategy<Value = Decimal> {
    (0u32..=6).prop_flat_map(move |escala| {
        (1..=max * 10i64.pow(escala)).prop_map(move |n| Decimal::new(n, escala))
    })
}

fn precio() -> impl Strategy<Value = Decimal> {
    prop_oneof![
        1 => Just(Decimal::ZERO),
        4 => (1i64..=2_000).prop_map(|c| Decimal::new(c, 2)),
        5 => decimal(50_000),
    ]
}

/// El ISC fijo es el 10 % del precio, el del sistema 03 no llega a tanto, y los
/// descuentos llegan al 50 %, así que la base nunca queda negativa. Su producto
/// no entra en promociones de monto.
fn linea(i: usize) -> impl Strategy<Value = Linea> {
    let datos = (
        prop_oneof![(1i64..=50).prop_map(Decimal::from), decimal(500)],
        select(vec![dec!(1), dec!(0.5), dec!(3), dec!(12), dec!(100)]),
        precio(),
        any::<bool>(),
        select(vec!["10", "10", "10", "20", "30"]),
        any::<bool>(),
    );
    let extras = (
        0..4u8,
        1i64..=100,
        prop::option::of((any::<bool>(), 0i64..=5_000)),
        any::<bool>(),
        0..4u8,
        0..3u8,
    );
    (datos, extras).prop_map(
        move |(
            (cantidad, factor, valor, incluye_impuesto, afectacion, especial),
            (isc, tasa_isc, descuento, icbper, producto, grupo),
        )| {
            let isc = match isc {
                1 => Some(Isc::AlValor {
                    tasa: Decimal::new(tasa_isc * 5, 1),
                }),
                2 => Some(Isc::MontoFijo {
                    monto: (valor / factor / dec!(10)).round_dp(6),
                }),
                3 => Some(Isc::PrecioPublico {
                    tasa: Decimal::new(tasa_isc * 5, 1),
                    precio_sugerido: Some((valor / factor / dec!(5)).trunc_with_scale(6)),
                }),
                _ => None,
            };
            let fijo = matches!(isc, Some(Isc::MontoFijo { .. } | Isc::PrecioPublico { .. }));
            Linea {
                linea_id: i.to_string(),
                producto_id: if fijo {
                    "isc-fijo".into()
                } else {
                    format!("p{producto}")
                },
                categoria_id: Some(format!("c{grupo}")),
                marca_id: (grupo > 0).then(|| format!("m{grupo}")),
                cantidad,
                factor,
                precio: PrecioLista {
                    lista_id: "l".into(),
                    lista_version: 1,
                    incluye_impuesto,
                    valor: Some(valor),
                    derivado: None,
                },
                precio_manual: None,
                descuento_manual: descuento.map(|(es_monto, d)| {
                    let p = Decimal::new(d, 2);
                    if es_monto {
                        DescuentoManual::Monto(
                            (valor * cantidad * p / dec!(100)).trunc_with_scale(2),
                        )
                    } else {
                        DescuentoManual::Porcentaje(p)
                    }
                }),
                afectacion_igv: afectacion.into(),
                codigo_tasa: (afectacion == "10" && especial).then(|| "especial".into()),
                isc,
                icbper,
            }
        },
    )
}

fn promocion(i: usize) -> impl Strategy<Value = Promocion> {
    let p = |n: u8| format!("p{n}");
    let regla = prop_oneof![
        (0..4u8, decimal(200)).prop_map(move |(n, min)| Regla::Volumen {
            producto_id: p(n),
            cantidad_minima_base: min,
        }),
        (0..4u8, prop::collection::vec(0..4u8, 1..3), any::<bool>()).prop_map(
            move |(n, otros, requiere_todos)| Regla::Combo {
                producto_beneficiado_id: p(n),
                requiere_productos: otros.into_iter().map(p).collect(),
                requiere_todos,
            }
        ),
        (0..3u8).prop_map(|n| Regla::Categoria {
            categoria_ids: vec![format!("c{n}")],
        }),
        (1..3u8).prop_map(|n| Regla::Marca {
            marca_ids: vec![format!("m{n}")],
        }),
        prop::collection::vec(0..4u8, 1..3).prop_map(move |ns| Regla::Producto {
            producto_ids: ns.into_iter().map(p).collect(),
        }),
    ];
    (regla, any::<bool>(), 1i64..=5_000, 16u8..=31).prop_map(
        move |(regla, es_monto, valor, vence)| {
            let por_producto = !matches!(regla, Regla::Categoria { .. } | Regla::Marca { .. });
            Promocion {
                id: format!("promo-{i}"),
                version: 1,
                regla,
                beneficio: if es_monto && por_producto {
                    Beneficio::MontoUnitario(Decimal::new(valor, 3))
                } else {
                    Beneficio::Porcentaje(Decimal::new(valor, 2))
                },
                vigente_hasta: fecha(vence),
            }
        },
    )
}

fn doc() -> impl Strategy<Value = Doc> {
    let lineas = (1usize..=8).prop_flat_map(|n| (0..n).map(linea).collect::<Vec<_>>());
    let promociones = (0usize..=5).prop_flat_map(|n| (0..n).map(promocion).collect::<Vec<_>>());
    let especial = select(vec![dec!(10.50), dec!(15.00), dec!(8.00)]);
    (lineas, promociones, especial).prop_map(|(lineas, promociones, especial)| Doc {
        tasas: vec![
            tasa("general", dec!(18.00), true),
            tasa("especial", especial, false),
        ],
        promociones,
        lineas,
    })
}

fn r2(d: Decimal) -> Decimal {
    d.round_dp_with_strategy(2, MidpointAwayFromZero)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(CASOS))]

    /// Total de línea = suma de conceptos; totales = suma de líneas; nada negativo.
    #[test]
    fn las_sumas_cuadran_y_nada_es_negativo(doc in doc()) {
        let d = doc.calcular();
        let suma = |f: fn(&sv_calculo::LineaCalculada) -> Decimal| d.lineas.iter().map(f).sum::<Decimal>();
        for l in &d.lineas {
            prop_assert_eq!(l.total, l.base_imponible + l.isc + l.igv + l.icbper);
            for m in [l.descuento, l.base_imponible, l.igv, l.isc, l.base_isc, l.icbper, l.total, l.tasa_igv] {
                prop_assert!(m >= Decimal::ZERO && m.scale() == 2, "{:?}", l);
            }
            for u in [l.valor_unitario, l.precio_unitario] {
                prop_assert!(u >= Decimal::ZERO && u.scale() == 6, "{:?}", l);
            }
            prop_assert!(l.afectacion_igv == AfectacionIgv::Gravado || l.igv.is_zero());
        }
        let t = &d.totales;
        prop_assert_eq!(t.total, suma(|l| l.total));
        prop_assert_eq!(t.total, t.gravado + t.exonerado + t.inafecto + t.igv + t.isc + t.icbper);
        prop_assert_eq!(t.gravado + t.exonerado + t.inafecto, suma(|l| l.base_imponible));
        prop_assert_eq!(t.igv, suma(|l| l.igv));
        prop_assert_eq!(t.isc, suma(|l| l.isc));
        prop_assert_eq!(t.afecto_isc, suma(|l| l.base_isc));
        prop_assert_eq!(t.descuentos, suma(|l| l.descuento));
    }

    /// El orden de las líneas y de las promociones no cambia ningún importe.
    #[test]
    fn el_orden_no_importa((doc, lineas, promociones) in doc().prop_flat_map(|d| {
        let l = Just(d.lineas.clone()).prop_shuffle();
        let p = Just(d.promociones.clone()).prop_shuffle();
        (Just(d), l, p)
    })) {
        let mut original = doc.calcular();
        let mut otro = doc.calcular_con(&promociones, &lineas);
        original.lineas.sort_by(|a, b| a.linea_id.cmp(&b.linea_id));
        otro.lineas.sort_by(|a, b| a.linea_id.cmp(&b.linea_id));
        prop_assert_eq!(original, otro);
    }

    /// R418: con impuesto incluido el total es el precio × cantidad; sin él, la
    /// base más el descuento es el bruto. El IGV difiere menos de 0.01 del teórico.
    #[test]
    fn el_total_respeta_el_precio_de_lista(doc in doc()) {
        let d = doc.calcular();
        for (l, c) in doc.lineas.iter().zip(&d.lineas) {
            let bruto = r2(l.precio.valor.unwrap() * l.cantidad);
            if l.precio.incluye_impuesto {
                prop_assert!(c.total - c.icbper <= bruto);
                if c.origen_descuento == OrigenDescuento::Ninguno {
                    prop_assert_eq!(c.total - c.icbper, bruto);
                    prop_assert!(c.descuento.is_zero());
                }
            } else {
                prop_assert_eq!(c.base_imponible + c.descuento, bruto);
            }
            let teorico = (c.base_imponible + c.isc) * c.tasa_igv / dec!(100);
            prop_assert!((c.igv - teorico).abs() < dec!(0.01), "{:?}", c);
        }
    }

    /// R512, R514: en el sistema 03 el ISC es base × tasa, y ni los descuentos ni
    /// el precio cobrado lo cambian.
    #[test]
    fn el_isc_03_solo_depende_del_precio_sugerido(doc in doc()) {
        let lineas: Vec<Linea> = doc.lineas.iter().cloned()
            .map(|l| {
                let precio_manual = l.precio.valor.map(|v| v * dec!(2));
                Linea { descuento_manual: None, precio_manual, ..l }
            })
            .collect();
        let (con, sin) = (doc.calcular(), doc.calcular_con(&[], &lineas));
        for ((l, a), b) in doc.lineas.iter().zip(&con.lineas).zip(&sin.lineas) {
            if let Some(Isc::PrecioPublico { tasa, .. }) = l.isc {
                prop_assert_eq!(a.isc, r2(a.base_isc * tasa / dec!(100)));
                prop_assert_eq!((a.isc, a.base_isc), (b.isc, b.base_isc));
            } else {
                prop_assert_eq!(a.base_isc, if l.isc.is_some() { a.base_imponible } else { Decimal::ZERO });
            }
            // R519: con lo informado se rehace el ISC (regla 3108 de SUNAT).
            prop_assert_eq!(a.sistema_isc, l.isc.map(|i| i.sistema()));
            prop_assert_eq!(a.tasa_isc.is_some(), matches!(a.sistema_isc, Some(SistemaIsc::AlValor | SistemaIsc::PrecioPublico)));
            if let Some(tasa) = a.tasa_isc {
                prop_assert!((a.isc - a.base_isc * tasa / dec!(100)).abs() <= dec!(0.02), "{:?}", a);
            }
        }
    }

    /// PRE-R4: el descuento es el mayor de los candidatos por separado, no su suma.
    #[test]
    fn los_descuentos_no_se_acumulan(doc in doc()) {
        let todos = doc.calcular();
        let sin_manual: Vec<Linea> = doc.lineas.iter().cloned()
            .map(|l| Linea { descuento_manual: None, ..l }).collect();
        let mut solos = vec![doc.calcular_con(&[], &doc.lineas)];
        solos.extend(doc.promociones.iter()
            .map(|p| doc.calcular_con(std::slice::from_ref(p), &sin_manual)));
        for (i, l) in todos.lineas.iter().enumerate() {
            let mayor = solos.iter().map(|d| d.lineas[i].descuento).max().unwrap();
            prop_assert_eq!(l.descuento, mayor);
        }
    }
}
