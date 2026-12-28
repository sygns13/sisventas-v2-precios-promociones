//! H-PRE-03 y H-PRE-04 por gRPC, con PostgreSQL y un Catálogo falso.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

mod comun;

use std::time::{Duration, Instant};

use comun::{
    aplicar,
    app::{App, BOTELLA, CAJA, CERVEZA, NORTE, PAPEL, PAQUETE, app, app_con, tenant},
    casos::{self, EXCLUIDAS},
    catalogo::{CatalogoFalso, producto, remotos},
    evento, filas,
    grpc::{Cliente, costo, linea, porcentaje, rechazo, venta},
};
use precios::{
    listas::{self, Autor},
    proto::{
        catalogo as pb_catalogo,
        precios::{
            CalcularImpuestosRequest, CotizarRequest, DescuentoManual, LineaCosto, LineaEntrada,
            descuento_manual::Valor,
        },
    },
    replicas::Catalogo,
};
use serde_json::{Value, json};
use sv_plataforma::testkit::{TENANT_A, TENANT_B};
use tonic::{Code, Request};
use uuid::Uuid;

impl App {
    async fn cliente(&self) -> Cliente {
        Cliente::nuevo(&self.grpc().await, &self.idp).await
    }

    /// Lista con esos precios; la primera es la predeterminada.
    async fn lista(&self, datos: Value, precios: &[(Uuid, Uuid, &str)]) -> Uuid {
        let a = Autor {
            tenant: tenant(TENANT_A),
            sub: "ana".into(),
        };
        let mut d = json!({"nombre": Uuid::now_v7(), "vigenteDesde": "2026-01-01"});
        d.as_object_mut()
            .unwrap()
            .extend(datos.as_object().unwrap().clone());
        let l = listas::crear(&self.pool, &a, serde_json::from_value(d).unwrap())
            .await
            .unwrap();
        if !precios.is_empty() {
            let items: Vec<Value> = precios
                .iter()
                .map(|(p, u, v)| json!({"productoId": p, "productoUnidadId": u, "valor": v}))
                .collect();
            let items = serde_json::from_value(json!({"items": items})).unwrap();
            // Todos los productos están en la réplica: no se llama a Catálogo.
            let r = remotos("http://127.0.0.1:1").await;
            listas::guardar_items(&self.pool, &r, &a, l.id, items)
                .await
                .unwrap();
        }
        l.id
    }
}

/// `(línea, código)` esperados.
fn e(errores: &[(&str, &str)]) -> Vec<(String, String)> {
    errores
        .iter()
        .map(|(l, c)| ((*l).to_owned(), (*c).to_owned()))
        .collect()
}

fn compra(lineas: Vec<LineaCosto>) -> CalcularImpuestosRequest {
    CalcularImpuestosRequest {
        tenant_id: TENANT_A.to_string(),
        fecha: "2026-12-15".into(),
        incluye_impuesto: true,
        lineas,
    }
}

#[tokio::test]
async fn casos_dorados_por_grpc() {
    let a = app().await;
    let c = a.cliente().await;
    let casos = casos::cargar(&a.pool).await;
    assert!(casos.len() >= 35, "{}", casos.len());
    for (n, _, _) in EXCLUIDAS {
        assert!(casos.iter().any(|c| c.nombre == n), "{n}");
    }
    let errores = |s: &tonic::Status| {
        assert_eq!(s.code(), Code::FailedPrecondition);
        let r = rechazo(s);
        let r = r.iter().map(|(l, c)| json!({"lineaId": l, "codigo": c}));
        json!({"errores": r.collect::<Vec<_>>()})
    };
    let mut compras = 0;
    for x in &casos {
        let r = c.cotizar(casos::a_cotizar(&x.cotizar)).await;
        let r = r.as_ref().map_or_else(errores, casos::de_cotizar);
        assert_eq!(r, x.esperado, "{}", x.nombre);
        if let Some(i) = &x.impuestos {
            compras += 1;
            let r = c.impuestos(casos::a_impuestos(i)).await;
            let r = r.as_ref().map_or_else(errores, casos::de_impuestos);
            assert_eq!(r, x.esperado_de_compra(), "compra: {}", x.nombre);
        }
    }
    assert!(compras >= 10, "{compras}");
}

#[tokio::test]
async fn un_error_por_linea() {
    let a = app().await;
    a.lista(json!({}), &[(PAPEL, CAJA, "100"), (CERVEZA, BOTELLA, "5")])
        .await;
    let c = a.cliente().await;
    // Cerveza inactiva, y papel sin su paquete.
    let baja = evento("catalogo/ejemplos/CatalogoSnapshot", TENANT_A, |v| {
        for p in v["data"]["productos"].as_array_mut().unwrap() {
            p["version"] = 99.into();
            if p["id"] == json!(CERVEZA) {
                p["activo"] = false.into();
            } else {
                for u in p["unidades"].as_array_mut().unwrap() {
                    u["activo"] = json!(u["id"] != json!(PAQUETE));
                }
            }
        }
    });
    aplicar(&a.pool, &Catalogo, &baja).await;

    let mut sin_tope = linea("6", PAPEL, CAJA, "1");
    sin_tope.descuento = porcentaje("10.01");
    let todas = vec![
        linea("5", CERVEZA, BOTELLA, "1"),
        linea("ok", PAPEL, CAJA, "1"),
        linea("4", PAPEL, PAQUETE, "1"),
        sin_tope,
        // Una unidad de otro producto.
        linea("3", PAPEL, BOTELLA, "1"),
    ];
    let s = c.cotizar(venta(TENANT_A, todas.clone())).await.unwrap_err();
    assert_eq!(s.code(), Code::FailedPrecondition);
    let espera = [
        ("5", "PRODUCTO_INACTIVO"),
        ("4", "UNIDAD_INVALIDA"),
        ("6", "DESCUENTO_SUPERA_TOPE"),
        ("3", "UNIDAD_INVALIDA"),
    ];
    assert_eq!(rechazo(&s), e(&espera));

    // Con uno que tampoco está en Catálogo, NOT_FOUND y todos los errores.
    let nuevo = Uuid::now_v7();
    let mut lineas = todas;
    lineas.push(linea("7", nuevo, nuevo, "1"));
    let s = c.cotizar(venta(TENANT_A, lineas)).await.unwrap_err();
    assert_eq!(s.code(), Code::NotFound);
    let mut espera = espera.to_vec();
    espera.push(("7", "PRODUCTO_DESCONOCIDO"));
    assert_eq!(rechazo(&s), e(&espera));

    // Una compra admite inactivos (R479), pero no una unidad ajena.
    let r = c
        .impuestos(compra(vec![
            costo("1", CERVEZA, BOTELLA, "11.80"),
            costo("2", PAPEL, PAQUETE, "11.80"),
        ]))
        .await
        .unwrap();
    assert_eq!(r.lineas.len(), 2);
    assert_eq!(r.lineas[1].base_imponible, "10.00");
    let s = c
        .impuestos(compra(vec![costo("1", PAPEL, BOTELLA, "1")]))
        .await
        .unwrap_err();
    assert_eq!(rechazo(&s), e(&[("1", "UNIDAD_INVALIDA")]));
}

#[tokio::test]
async fn cada_empresa_con_sus_precios() {
    let a = app().await;
    a.lista(json!({}), &[(PAPEL, CAJA, "100")]).await;
    let c = a.cliente().await;
    let pedir = |t| c.cotizar(venta(t, vec![linea("1", PAPEL, CAJA, "2")]));
    let r = pedir(TENANT_A).await.unwrap();
    assert_eq!(r.totales.unwrap().total, "236.00");
    // B tiene el mismo producto y ninguna lista.
    let s = pedir(TENANT_B).await.unwrap_err();
    assert_eq!(rechazo(&s), e(&[("1", "SIN_PRECIO")]));
    // Una empresa sin réplica: el producto de A no existe para ella.
    let s = pedir(Uuid::now_v7()).await.unwrap_err();
    assert_eq!(s.code(), Code::NotFound);
    let pedidos = a.catalogo.pedidos.lock().unwrap().clone();
    assert_eq!(pedidos.len(), 1);
    assert_ne!(pedidos[0].tenant_id, TENANT_A.to_string());
}

#[tokio::test]
async fn producto_que_aun_no_llega_por_eventos() {
    let a = app().await;
    let c = a.cliente().await;
    let (p, base, caja) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    a.catalogo
        .productos
        .lock()
        .unwrap()
        .push((TENANT_A, producto(p, base, caja, "12")));
    a.lista(json!({}), &[]).await;
    // Su precio llega después: la venta usa uno manual.
    let mut l = linea("1", p, caja, "1");
    l.precio_manual = "100".into();
    let v = venta(TENANT_A, vec![l, linea("2", p, base, "1")]);
    let s = c.cotizar(v.clone()).await.unwrap_err();
    assert_eq!(rechazo(&s), e(&[("2", "SIN_PRECIO")]));
    // ISC fijo: 2.25 × 12.
    let mut solo = v;
    solo.lineas.truncate(1);
    let r = c.cotizar(solo).await.unwrap();
    assert_eq!(r.lineas[0].isc, "27.00");
    // Quedó en la réplica: un solo pedido, sin repetir ids.
    let pedidos = a.catalogo.pedidos.lock().unwrap().clone();
    assert_eq!(pedidos.len(), 1);
    assert_eq!(pedidos[0].ids, [p.to_string()]);

    // Sin Catálogo no se sabe si existe.
    let a = app_con(CatalogoFalso::default(), "http://127.0.0.1:1").await;
    let c = a.cliente().await;
    let v = venta(TENANT_A, vec![linea("1", p, base, "1")]);
    assert_eq!(c.cotizar(v).await.unwrap_err().code(), Code::Unavailable);
    let s = c.impuestos(compra(vec![costo("1", p, base, "1")])).await;
    assert_eq!(s.unwrap_err().code(), Code::Unavailable);
}

/// ISC 03 de un producto pedido a Catálogo: el precio sugerido llega por gRPC.
#[tokio::test]
async fn isc_03_de_un_producto_que_aun_no_llega() {
    let a = app().await;
    let c = a.cliente().await;
    let [con, uc, sin, us] = [(); 4].map(|()| Uuid::now_v7());
    for (id, unidad, sugerido) in [(con, uc, Some("37.00")), (sin, us, None)] {
        let mut p = producto(id, unidad, Uuid::now_v7(), "12");
        p.isc = Some(pb_catalogo::Isc {
            sistema: "03".into(),
            valor: Some(pb_catalogo::isc::Valor::Tasa("27.8".into())),
            precio_sugerido: sugerido.map(Into::into),
        });
        a.catalogo.productos.lock().unwrap().push((TENANT_A, p));
    }
    a.lista(json!({}), &[]).await;
    let manual = |id: &str, p, u| {
        let mut l = linea(id, p, u, "1");
        l.precio_manual = "23.50".into();
        l
    };
    let v = venta(TENANT_A, vec![manual("1", con, uc), manual("2", sin, us)]);
    let s = c.cotizar(v.clone()).await.unwrap_err();
    assert_eq!(rechazo(&s), e(&[("2", "SIN_PRECIO_SUGERIDO")]));
    let mut solo = v;
    solo.lineas.truncate(1);
    let r = c.cotizar(solo).await.unwrap();
    let l = &r.lineas[0];
    // 37.00 × 0.847 = 31.34; × 27.8 % = 8.71 (fixture isc-03-lista-sin-igv).
    assert_eq!(
        (&*l.base_isc, &*l.isc, &*l.total),
        ("31.34", "8.71", "38.01")
    );
    assert_eq!((&*l.sistema_isc, &*l.tasa_isc), ("03", "27.8"));
    assert_eq!(r.totales.unwrap().afecto_isc, "31.34");
}

#[tokio::test]
async fn precio_manual_y_lista_pedida() {
    let a = app().await;
    let c = a.cliente().await;
    let pedir = |lista: Option<Uuid>, local: Option<Uuid>, precio: &str| {
        let mut l = linea("1", PAPEL, CAJA, "1");
        l.precio_manual = precio.into();
        let mut v = venta(TENANT_A, vec![l]);
        v.lista_id = lista.map(|l| l.to_string()).unwrap_or_default();
        if let Some(l) = local {
            v.establecimiento_id = l.to_string();
        }
        c.cotizar(v)
    };
    let sin_precio = |s: tonic::Status| assert_eq!(rechazo(&s), e(&[("1", "SIN_PRECIO")]));

    // Sin ninguna lista no se sabe si 118 incluye el impuesto.
    sin_precio(pedir(None, None, "118").await.unwrap_err());
    let general = a.lista(json!({"incluyeImpuesto": true}), &[]).await;
    let norte = a.lista(json!({"establecimientoIds": [NORTE]}), &[]).await;
    let mayorista = a
        .lista(json!({"incluyeImpuesto": true}), &[(PAPEL, CAJA, "59")])
        .await;
    sin_precio(pedir(None, None, "").await.unwrap_err());
    // La unidad no tiene precio: rige la base de la lista que se lo daría (R480).
    for (pedida, local, lista, total) in [
        (None, None, general, "118.00"),
        (None, Some(NORTE), norte, "139.24"),
        (Some(general), Some(NORTE), general, "118.00"),
        (Some(mayorista), None, mayorista, "118.00"),
    ] {
        let r = pedir(pedida, local, "118").await.unwrap();
        let l = &r.lineas[0];
        assert_eq!((&l.total, &l.lista_id), (&total.into(), &lista.to_string()));
        assert!(l.precio_manual && l.lista_version == 1);
    }
    let r = pedir(Some(mayorista), None, "").await.unwrap();
    assert_eq!(r.lineas[0].total, "59.00");
    assert!(!r.lineas[0].precio_manual);
    // Una lista de otro establecimiento, o que no existe, no da precio ni base.
    for ajena in [norte, Uuid::now_v7()] {
        sin_precio(pedir(Some(ajena), None, "118").await.unwrap_err());
    }
}

#[tokio::test]
async fn tope_por_roles() {
    let a = app().await;
    a.lista(json!({}), &[(PAPEL, CAJA, "100")]).await;
    let c = a.cliente().await;
    let mut l = linea("1", PAPEL, CAJA, "1");
    l.descuento = porcentaje("50");
    for (roles, previo, pasa) in [
        (&["vendedor"][..], "", false),
        (&["vendedor", "empresa-admin"], "", true),
        (&["vendedor", "almacenero"], "", false),
        (&[], "", false),
        // Un cliente anterior a roles_usuario.
        (&[], "empresa-owner", true),
        (&["cajero"], "empresa-owner", true),
    ] {
        #[allow(deprecated)]
        let v = CotizarRequest {
            roles_usuario: roles.iter().map(|r| (*r).to_owned()).collect(),
            rol_usuario: previo.into(),
            ..venta(TENANT_A, vec![l.clone()])
        };
        match c.cotizar(v).await {
            Ok(r) => assert!(
                pasa && r.lineas[0].origen_descuento == "MANUAL",
                "{roles:?}"
            ),
            Err(s) => {
                assert!(!pasa, "{roles:?}");
                assert_eq!(rechazo(&s), e(&[("1", "DESCUENTO_SUPERA_TOPE")]));
            }
        }
    }
    // El descuento del proveedor no tiene tope.
    let mut l = costo("1", PAPEL, CAJA, "118");
    l.descuento = porcentaje("50");
    let r = c.impuestos(compra(vec![l])).await.unwrap();
    assert_eq!(r.totales.unwrap().total, "59.00");
}

#[tokio::test]
async fn peticiones_mal_formadas() {
    type Cambio = fn(&mut CotizarRequest);
    fn l(v: &mut CotizarRequest) -> &mut LineaEntrada {
        &mut v.lineas[1]
    }
    fn descuento(valor: Option<Valor>) -> Option<DescuentoManual> {
        Some(DescuentoManual { valor })
    }
    let a = app().await;
    a.lista(json!({}), &[(PAPEL, CAJA, "1")]).await;
    let c = a.cliente().await;
    let valida = venta(
        TENANT_A,
        vec![linea("1", PAPEL, CAJA, "1"), linea("2", PAPEL, CAJA, "1")],
    );
    c.cotizar(valida.clone()).await.unwrap();
    let casos: [(&str, Cambio); 17] = [
        ("tenant_id", |v| v.tenant_id = "x".into()),
        ("establecimiento_id", |v| v.establecimiento_id.clear()),
        ("fecha", |v| v.fecha = "15/12/2026".into()),
        ("lista_id", |v| v.lista_id = "general".into()),
        ("lineas", |v| v.lineas.clear()),
        ("lineas", |v| {
            v.lineas = (0..1001)
                .map(|n| linea(&n.to_string(), PAPEL, CAJA, "1"))
                .collect();
        }),
        ("lineas[1].linea_id", |v| l(v).linea_id.clear()),
        ("lineas[1].linea_id", |v| l(v).linea_id = "1".into()),
        ("lineas[1].producto_id", |v| l(v).producto_id.clear()),
        ("lineas[1].producto_unidad_id", |v| {
            l(v).producto_unidad_id = Uuid::nil().to_string();
        }),
        ("lineas[1].cantidad", |v| l(v).cantidad = "0".into()),
        ("lineas[1].cantidad", |v| l(v).cantidad = "-1".into()),
        ("lineas[1].cantidad", |v| l(v).cantidad = "1.1234567".into()),
        ("lineas[1].precio_manual", |v| {
            l(v).precio_manual = "1e3".into();
        }),
        ("lineas[1].descuento", |v| l(v).descuento = descuento(None)),
        ("lineas[1].descuento", |v| {
            l(v).descuento = descuento(Some(Valor::Monto("-5".into())));
        }),
        ("lineas[1].descuento", |v| l(v).descuento = porcentaje("")),
    ];
    for (campo, cambio) in casos {
        let mut v = valida.clone();
        cambio(&mut v);
        let s = c.cotizar(v).await.unwrap_err();
        assert_eq!(s.code(), Code::InvalidArgument, "{campo}: {s:?}");
        assert!(s.message().starts_with(&format!("{campo}: ")), "{s:?}");
    }
    let s = c
        .impuestos(compra(vec![costo("1", PAPEL, CAJA, "-1")]))
        .await;
    let s = s.unwrap_err();
    assert_eq!(s.code(), Code::InvalidArgument);
    assert!(
        s.message().starts_with("lineas[0].costo_unitario: "),
        "{s:?}"
    );
}

/// El documento más grande del contrato, con promociones de muchos ids: el
/// cálculo sale del *executor* y da lo mismo.
#[tokio::test]
async fn mil_lineas() {
    let a = app().await;
    a.lista(json!({}), &[(PAPEL, CAJA, "10")]).await;
    let mut ids: Vec<Uuid> = (0..999).map(|_| Uuid::now_v7()).collect();
    ids.push(PAPEL);
    let mut tx = sv_plataforma::datos::TxTenant::iniciar(&a.pool, tenant(TENANT_A))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO promociones (id, tenant_id, nombre, tipo, regla, beneficio_tipo, beneficio_valor,
                vigente_desde, vigente_hasta)
         VALUES (gen_random_uuid(), $1, 'P', 'PRODUCTO', $2, 'PORCENTAJE', 50, '2026-01-01', '2100-01-01')",
    )
    .bind(TENANT_A)
    .bind(json!({"productoIds": ids}))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.confirmar().await.unwrap();
    let c = a.cliente().await;
    let lineas = (0..1000).map(|n| linea(&n.to_string(), PAPEL, CAJA, "1"));
    let r = c.cotizar(venta(TENANT_A, lineas.collect())).await.unwrap();
    assert_eq!(r.lineas.len(), 1000);
    assert_eq!(r.lineas[999].linea_id, "999");
    assert_eq!(r.totales.unwrap().gravado, "5000.00");
}

#[tokio::test]
async fn respeta_el_plazo_del_cliente() {
    let a = app().await;
    a.lista(json!({}), &[(PAPEL, CAJA, "1")]).await;
    let c = a.cliente().await;
    let v = venta(TENANT_A, vec![linea("1", PAPEL, CAJA, "1")]);
    c.cotizar(v.clone()).await.unwrap();
    // La lectura espera este candado.
    let owner = a.owner().await;
    let mut tx = owner.begin().await.unwrap();
    sqlx::query("LOCK TABLE r_productos IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await
        .unwrap();
    let inicio = Instant::now();
    // Más llamadas que conexiones del pool: ninguna queda retenida.
    for _ in 0..6 {
        let mut p = Request::new(v.clone());
        p.metadata_mut()
            .insert("grpc-timeout", "200m".parse().unwrap());
        let s = c.cotizar_con(p).await.unwrap_err();
        assert!(
            matches!(s.code(), Code::DeadlineExceeded | Code::Cancelled),
            "{s:?}"
        );
    }
    assert!(inicio.elapsed() < Duration::from_secs(4));
    tx.rollback().await.unwrap();
    c.cotizar(v).await.unwrap();
}

/// Un fallo propio no muestra su detalle.
#[tokio::test]
async fn fallo_interno() {
    let a = app().await;
    let c = a.cliente().await;
    assert_eq!(filas(&a.pool, TENANT_A, "r_productos", "id").await.len(), 2);
    sqlx::query("ALTER TABLE r_productos RENAME TO r_otros")
        .execute(&a.owner().await)
        .await
        .unwrap();
    let s = c
        .cotizar(venta(TENANT_A, vec![linea("1", PAPEL, CAJA, "1")]))
        .await
        .unwrap_err();
    assert_eq!((s.code(), s.message()), (Code::Internal, "error interno"));
}
