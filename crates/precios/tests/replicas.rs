//! Réplicas desde eventos repetidos, en desorden y snapshots viejos.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

mod comun;

use comun::{aplicar, bd, evento, filas, hasta};
use precios::replicas::{Catalogo, Organizacion, consumidor_catalogo, consumidor_organizacion};
use serde_json::{Value, json};
use sv_plataforma::{
    datos::TxTenant,
    eventos::{ErrorManejador, Evento, Manejador as _, consumir, subject_nats},
    testkit::{TENANT_A, TENANT_B, nats},
};
use tokio_util::sync::CancellationToken;

const REGISTRADO: &str = "catalogo/ejemplos/ProductoRegistrado";
const ACTUALIZADO: &str = "catalogo/ejemplos/ProductoActualizado";
const DE_BAJA: &str = "catalogo/ejemplos/ProductoDadoDeBaja";
const REFERENCIA: &str = "catalogo/ejemplos/ReferenciaCatalogoActualizada";
const CATALOGO: &str = "catalogo/ejemplos/CatalogoSnapshot";
const TASAS: &str = "organizacion/ejemplos/TasasImpuestoActualizadas";
const MODULOS: &str = "organizacion/ejemplos/ModulosEmpresaActualizados";
const ESTABLECIMIENTO: &str = "organizacion/ejemplos/EstablecimientoActualizado";
const ORGANIZACION: &str = "organizacion/ejemplos/OrganizacionSnapshot";

fn igual(_: &mut Value) {}

/// Cualquier orden, con repetidos, termina en la versión 3.
#[tokio::test]
async fn producto_en_desorden_y_duplicado() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let [v1, v2, v3] = [REGISTRADO, ACTUALIZADO, DE_BAJA].map(|e| evento(e, TENANT_A, igual));
    for orden in [
        [&v1, &v2, &v3, &v3],
        [&v3, &v2, &v1, &v2],
        [&v2, &v3, &v1, &v3],
        [&v3, &v1, &v3, &v2],
    ] {
        let mut tx = TxTenant::iniciar(&pool, v1.tenant).await.unwrap();
        sqlx::query("DELETE FROM r_producto_unidades")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("DELETE FROM r_productos")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.confirmar().await.unwrap();
        for e in orden {
            aplicar(&pool, &Catalogo, e).await;
        }
        let p = filas(&pool, TENANT_A, "r_productos", "id").await;
        assert_eq!(p.len(), 1);
        assert_eq!(
            (&p[0]["version"], &p[0]["activo"]),
            (&json!(3), &json!(false))
        );
        let u = filas(&pool, TENANT_A, "r_producto_unidades", "factor").await;
        let factores: Vec<_> = u
            .iter()
            .map(|u| (&u["abreviatura"], &u["es_base"]))
            .collect();
        assert_eq!(
            factores,
            [
                (&json!("PQT"), &json!(true)),
                (&json!("CJ10"), &json!(false))
            ]
        );
    }
}

#[tokio::test]
async fn producto_con_todos_sus_campos() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let e = evento(ACTUALIZADO, TENANT_A, |v| {
        v["data"]["isc"] = json!({"sistema": "02", "monto": "2.25"});
        v["data"]["codigoTasa"] = json!("IGV 10,5 %");
        v["data"]["icbper"] = json!(true);
        v["data"]["marcaId"] = Value::Null;
        v["data"]["unidades"][1]["factor"] = json!("0.125");
    });
    aplicar(&pool, &Catalogo, &e).await;
    let p = &filas(&pool, TENANT_A, "r_productos", "id").await[0];
    assert_eq!(p["isc"], json!({"sistema": "02", "monto": "2.25"}));
    assert_eq!(p["codigo_tasa"], "IGV 10,5 %");
    assert_eq!((&p["icbper"], &p["marca_id"]), (&json!(true), &Value::Null));
    assert_eq!(
        (&p["codigo"], &p["afectacion_igv"]),
        (&json!("PAP-A4-75"), &json!("10"))
    );
    let u = filas(&pool, TENANT_A, "r_producto_unidades", "factor").await;
    assert_eq!(u[0]["factor"].to_string(), "0.125");

    // Una unidad que ya no viene desaparece.
    let e = evento(ACTUALIZADO, TENANT_A, |v| {
        v["data"]["version"] = json!(9);
        v["data"]["unidades"].as_array_mut().unwrap().pop();
    });
    aplicar(&pool, &Catalogo, &e).await;
    assert_eq!(
        filas(&pool, TENANT_A, "r_producto_unidades", "id")
            .await
            .len(),
        1
    );
    let p = &filas(&pool, TENANT_A, "r_productos", "id").await[0];
    assert_eq!(p["isc"], Value::Null);
}

/// El precio sugerido del ISC 03 llega igual por evento y por snapshot; un
/// producto anterior a `04` T10 no lo trae (R507).
#[tokio::test]
async fn precio_sugerido_del_isc_03() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let con = json!({"sistema": "03", "tasa": "27.8", "precioSugerido": "37.00"});
    let sin = json!({"sistema": "03", "tasa": "27.8"});
    for (i, isc) in [&con, &sin].into_iter().enumerate() {
        let e = evento(ACTUALIZADO, TENANT_A, |v| {
            v["data"]["version"] = json!(10 + i);
            v["data"]["isc"] = isc.clone();
        });
        aplicar(&pool, &Catalogo, &e).await;
        let p = &filas(&pool, TENANT_A, "r_productos", "id").await[0];
        assert_eq!(&p["isc"], isc);
    }
    let e = evento(CATALOGO, TENANT_B, |v| {
        v["data"]["productos"][0]["isc"] = con.clone();
    });
    aplicar(&pool, &Catalogo, &e).await;
    let p = filas(&pool, TENANT_B, "r_productos", "id").await;
    assert_eq!(p.iter().filter(|p| p["isc"] == con).count(), 1);
}

/// Un snapshot viejo no pisa un evento más nuevo, pero completa lo que falta.
#[tokio::test]
async fn snapshot_de_catalogo_viejo() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let nuevo = evento(ACTUALIZADO, TENANT_A, |v| {
        v["data"]["version"] = json!(7);
        v["data"]["nombre"] = json!("Nuevo");
    });
    aplicar(&pool, &Catalogo, &nuevo).await;
    let viejo = evento(CATALOGO, TENANT_A, igual);
    aplicar(&pool, &Catalogo, &viejo).await;
    aplicar(&pool, &Catalogo, &viejo).await;
    let p = filas(&pool, TENANT_A, "r_productos", "version DESC").await;
    assert_eq!(p[0]["nombre"], "Nuevo");
    let total = viejo.data["productos"].as_array().unwrap().len();
    assert_eq!(p.len(), total);

    // Solo categorías y marcas.
    let r = filas(&pool, TENANT_A, "r_referencias", "id").await;
    let nombres: Vec<_> = r.iter().map(|r| r["nombre"].as_str().unwrap()).collect();
    assert_eq!(nombres, ["Papelería", "Bebidas", "Andina"]);
    let id = r[1]["id"].clone();
    for (version, nombre) in [(3, "Bebidas y jugos"), (2, "Viejo")] {
        let e = evento(REFERENCIA, TENANT_A, |v| {
            v["data"] = json!({"tipo": "CATEGORIA", "id": id, "nombre": nombre, "activo": true, "version": version});
        });
        aplicar(&pool, &Catalogo, &e).await;
    }
    let r = filas(&pool, TENANT_A, "r_referencias", "id").await;
    assert_eq!(r[1]["nombre"], "Bebidas y jugos");
}

#[tokio::test]
async fn organizacion_en_desorden() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let cerrada = evento(TASAS, TENANT_A, |v| {
        v["data"]["tasas"][0]["version"] = json!(2);
        v["data"]["tasas"][0]["vigenteHasta"] = json!("2026-12-31");
    });
    let apagado = evento(MODULOS, TENANT_A, |v| {
        v["data"]["modulos"]["promociones"] = json!(false)
    });
    let local = evento(ESTABLECIMIENTO, TENANT_A, |v| {
        v["data"]["version"] = json!(4);
        v["data"]["nombre"] = json!("Almacén Sur");
    });
    let snapshot = evento(ORGANIZACION, TENANT_A, igual);
    let eventos = [&cerrada, &apagado, &local, &snapshot];
    let mut esperado = None;
    // Rotar deja el snapshot (viejo) al final, al principio y en medio.
    for inicio in 0..eventos.len() {
        let mut tx = TxTenant::iniciar(&pool, snapshot.tenant).await.unwrap();
        for t in ["r_tasas", "r_tenant", "r_establecimientos"] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {t}")))
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        tx.confirmar().await.unwrap();
        for i in 0..eventos.len() * 2 {
            aplicar(&pool, &Organizacion, eventos[(inicio + i) % eventos.len()]).await;
        }
        let r = (
            filas(&pool, TENANT_A, "r_tasas", "id").await,
            filas(&pool, TENANT_A, "r_tenant", "tenant_id").await,
            filas(&pool, TENANT_A, "r_establecimientos", "id").await,
        );
        assert_eq!(r.0.len(), 2);
        assert_eq!(r.0[0]["vigente_hasta"], "2026-12-31");
        assert_eq!(
            (&r.1[0]["promociones_on"], &r.1[0]["version"]),
            (&json!(false), &json!(3))
        );
        assert_eq!(
            (&r.2[0]["nombre"], &r.2[1]["nombre"]),
            (&json!("Principal"), &json!("Almacén Sur"))
        );
        assert_eq!(esperado.get_or_insert_with(|| r.clone()), &r);
    }
}

/// Reintentar no arregla un evento que no cumple el contrato: va a la DLQ.
#[tokio::test]
async fn eventos_invalidos_son_permanentes() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let casos = [
        evento(REGISTRADO, TENANT_A, |v| {
            v["data"]["unidades"][0]["factor"] = json!("0")
        }),
        evento(REGISTRADO, TENANT_A, |v| {
            v["data"]["isc"] = json!({"sistema": "09", "tasa": "1"})
        }),
        evento(REGISTRADO, TENANT_A, |v| {
            v["data"].as_object_mut().unwrap().remove("version");
        }),
        evento(MODULOS, TENANT_A, igual),
    ];
    for e in &casos {
        let mut tx = TxTenant::iniciar(&pool, e.tenant).await.unwrap();
        let r = Catalogo.manejar(&mut tx, e).await;
        assert!(matches!(r, Err(ErrorManejador::Permanente(_))), "{r:?}");
    }
    let mut tx = TxTenant::iniciar(&pool, casos[0].tenant).await.unwrap();
    let r = Organizacion.manejar(&mut tx, &casos[0]).await;
    assert!(matches!(r, Err(ErrorManejador::Permanente(_))), "{r:?}");
}

/// Por JetStream, con los consumidores reales: dos empresas, desorden y el
/// mismo evento publicado dos veces.
#[tokio::test]
async fn por_jetstream() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let servidor = nats().await;
    let c = servidor.conectar().await;
    servidor
        .crear_streams(&c, &["catalogo", "organizacion"])
        .await;
    let parar = CancellationToken::new();
    let _guardia = parar.clone().drop_guard();
    tokio::spawn(consumir(
        pool.clone(),
        c.clone(),
        consumidor_catalogo().unwrap(),
        Catalogo,
        parar.clone(),
    ));
    tokio::spawn(consumir(
        pool.clone(),
        c.clone(),
        consumidor_organizacion().unwrap(),
        Organizacion,
        parar,
    ));

    let publicar = async |e: &Evento| {
        let cuerpo = e.a_json().unwrap();
        c.js.publish(subject_nats(&e.tipo).unwrap(), cuerpo.into())
            .await
            .unwrap()
            .await
            .unwrap();
    };
    let baja = evento(DE_BAJA, TENANT_A, igual);
    for e in [
        &baja,
        &evento(REGISTRADO, TENANT_A, igual),
        &baja,
        &evento(
            "catalogo/ejemplos/UnidadVentaProductoActualizada",
            TENANT_A,
            igual,
        ),
        &evento(CATALOGO, TENANT_B, igual),
        &evento(ORGANIZACION, TENANT_B, igual),
        &evento(MODULOS, TENANT_A, igual),
    ] {
        publicar(e).await;
    }
    // El repetido cuenta una vez; el de unidades no llega.
    hasta("réplicas completas", || async {
        filas(&pool, TENANT_A, "r_tenant", "version").await.len() == 1
            && filas(&pool, TENANT_B, "r_tenant", "version").await.len() == 1
            && filas(&pool, TENANT_B, "r_productos", "id").await.len() == 2
            && filas(&pool, TENANT_A, "r_productos", "id").await.len() == 1
            && filas(&pool, TENANT_A, "inbox", "1").await.len() == 3
    })
    .await;
    assert_eq!(
        filas(&pool, TENANT_A, "r_productos", "id").await[0]["version"],
        3
    );
    assert_eq!(filas(&pool, TENANT_A, "r_tasas", "id").await.len(), 0);
    assert_eq!(filas(&pool, TENANT_B, "r_tasas", "id").await.len(), 2);
}
