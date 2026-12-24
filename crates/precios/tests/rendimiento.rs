//! PRE-NF1: `Cotizar` p95 < 20 ms con 50 líneas y 5 promociones activas, por
//! gRPC y con PostgreSQL. Solo vale en *release* y sin otra carga en la PC:
//! `task rendimiento`. Las 1 000 cotizaciones/s se miden con `task carga`.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

mod comun;

use std::time::{Duration, Instant};

use comun::{
    app::{app, tenant},
    contratos,
    grpc::{Cliente, linea, venta},
};
use sv_plataforma::datos::TxTenant;
use uuid::Uuid;

const LINEAS: usize = 50;
const PEDIDOS: usize = 2000;
const MAXIMO: Duration = Duration::from_millis(20);

/// Producto o unidad `n` de `carga/datos.sql`.
fn id(clase: char, n: usize) -> Uuid {
    format!("00000000-0000-7000-800{clase}-{n:012x}")
        .parse()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "mide tiempos: task rendimiento"]
async fn cotizar_p95() {
    let a = app().await;
    let sql = std::fs::read_to_string(contratos().join("../carga/datos.sql")).unwrap();
    let tenants = [Uuid::now_v7(), Uuid::now_v7()];
    let owner = a.owner().await;
    // Sin autoanalyze: con muchas empresas, una nueva no llega al 10 % que lo dispara.
    for t in ["r_productos", "r_producto_unidades", "items_lista"] {
        let sql = format!("ALTER TABLE {t} SET (autovacuum_enabled = false)");
        let sql = sqlx::AssertSqlSafe(sql);
        sqlx::raw_sql(sql).execute(&owner).await.unwrap();
    }
    for t in tenants {
        // La segunda queda como recién cargada: las estadísticas no la conocen.
        sqlx::query("ANALYZE").execute(&owner).await.unwrap();
        let mut tx = TxTenant::iniciar(&a.pool, tenant(t)).await.unwrap();
        let sql = sqlx::AssertSqlSafe(sql.replace("{TENANT}", &t.to_string()));
        sqlx::raw_sql(sql).execute(&mut *tx).await.unwrap();
        tx.confirmar().await.unwrap();
    }

    let c = Cliente::nuevo(&a.grpc().await, &a.idp).await;
    let mut tiempos = Vec::with_capacity(PEDIDOS);
    let mut con_promocion = 0;
    for n in 0..PEDIDOS + 50 {
        // Las 20 primeras son las de las promociones; el resto cambia en cada pedido.
        let lineas = (1..=LINEAS).map(|l| {
            let p = if l <= 20 {
                l
            } else {
                20 + (n * 37 + l * 191) % 9_900
            };
            linea(&l.to_string(), id('a', p), id('b', p), "2.5")
        });
        let v = venta(tenants[n % 2], lineas.collect());
        let inicio = Instant::now();
        let r = c.cotizar(v).await.unwrap();
        // Los primeros abren conexiones y llenan la caché.
        if n >= 50 {
            tiempos.push(inicio.elapsed());
        }
        assert_eq!(r.lineas.len(), LINEAS);
        let ids = r.lineas.iter().map(|l| l.promocion_id.as_str());
        con_promocion = ids
            .filter(|p| !p.is_empty())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
    }
    assert_eq!(con_promocion, 5, "las cinco promociones se aplican");
    tiempos.sort_unstable();
    let p = |c: usize| tiempos[PEDIDOS * c / 100];
    println!(
        "Cotizar, {LINEAS} líneas y 5 promociones: p50 {:?}, p95 {:?}, p99 {:?}",
        p(50),
        p(95),
        p(99)
    );
    assert!(p(95) < MAXIMO, "p95 {:?} ≥ {MAXIMO:?}", p(95));
}
