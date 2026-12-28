//! Migraciones: RLS en todas las tablas de empresa, restricciones e ICBPER.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

mod comun;

use std::fs;

use comun::{aplicar, bd, contratos, evento, filas};
use precios::{
    MIGRACIONES,
    replicas::{Catalogo, Organizacion},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool, migrate::Migrator};
use sv_plataforma::{
    datos::{CODIGO_SIN_PRIVILEGIO, CODIGO_UNICO, TxTenant, es_codigo},
    tenant::TenantId,
    testkit::{TENANT_A, TENANT_B, postgres},
};
use uuid::Uuid;

const TABLAS: [&str; 12] = [
    "items_lista",
    "lista_establecimientos",
    "listas_precios",
    "politica_descuento",
    "promocion_establecimientos",
    "promociones",
    "r_establecimientos",
    "r_producto_unidades",
    "r_productos",
    "r_referencias",
    "r_tasas",
    "r_tenant",
];

async fn sql(pool: &PgPool, tenant: Uuid, texto: &str) -> Result<u64, sqlx::Error> {
    let mut tx = TxTenant::iniciar(pool, TenantId::try_from(tenant).unwrap()).await?;
    let r = sqlx::query(AssertSqlSafe(texto.to_owned()))
        .execute(&mut *tx)
        .await?;
    tx.confirmar().await?;
    Ok(r.rows_affected())
}

/// Una fila en cada tabla propia de la empresa.
async fn sembrar(pool: &PgPool, t: Uuid) {
    let [lista, promo, x] = [(); 3].map(|()| Uuid::now_v7());
    for s in [
        format!(
            "INSERT INTO listas_precios (id, tenant_id, nombre, predeterminada, vigente_desde) VALUES ('{lista}', '{t}', 'General', true, '2026-01-01')"
        ),
        format!("INSERT INTO lista_establecimientos VALUES ('{t}', '{lista}', '{x}')"),
        format!(
            "INSERT INTO items_lista (id, tenant_id, lista_id, producto_id, producto_unidad_id, valor) VALUES ('{x}', '{t}', '{lista}', '{x}', '{x}', 1)"
        ),
        format!(
            "INSERT INTO promociones (id, tenant_id, nombre, tipo, regla, beneficio_tipo, beneficio_valor, vigente_desde, vigente_hasta) VALUES ('{promo}', '{t}', 'P', 'MARCA', '{{}}', 'PORCENTAJE', 5, '2026-01-01', '2026-02-01')"
        ),
        format!("INSERT INTO promocion_establecimientos VALUES ('{t}', '{promo}', '{x}')"),
        format!("INSERT INTO politica_descuento VALUES ('{t}', 'vendedor', 10)"),
    ] {
        sql(pool, t, &s).await.unwrap();
    }
    aplicar(
        pool,
        &Catalogo,
        &evento("catalogo/ejemplos/CatalogoSnapshot", t, |_| {}),
    )
    .await;
    aplicar(
        pool,
        &Organizacion,
        &evento("organizacion/ejemplos/OrganizacionSnapshot", t, |_| {}),
    )
    .await;
}

/// Toda tabla con `tenant_id` tiene RLS forzada, y la lista de arriba está completa.
#[tokio::test]
async fn rls_en_todas_las_tablas() {
    let bd = bd().await;
    let owner = sv_plataforma::datos::abrir(&bd.owner, 1).await.unwrap();
    let tablas: Vec<(String, bool)> = sqlx::query_as(
        "SELECT c.relname::text, c.relrowsecurity AND c.relforcerowsecurity
           FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'tenant_id'
          WHERE c.relkind = 'r' AND c.relnamespace = 'public'::regnamespace
            AND c.relname NOT IN ('outbox', 'inbox', 'idempotencia') ORDER BY 1",
    )
    .fetch_all(&owner)
    .await
    .unwrap();
    assert_eq!(tablas, TABLAS.map(|t| (t.to_owned(), true)));
}

#[tokio::test]
async fn una_empresa_no_ve_ni_cambia_lo_de_otra() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    sembrar(&pool, TENANT_A).await;
    sembrar(&pool, TENANT_B).await;
    for tabla in TABLAS {
        for t in [TENANT_A, TENANT_B] {
            let f = filas(&pool, t, tabla, "1").await;
            assert!(!f.is_empty(), "{tabla} vacía");
            assert!(f.iter().all(|f| f["tenant_id"] == t.to_string()), "{tabla}");
        }
        // Sin empresa no se ve nada.
        let n: Result<i64, _> =
            sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {tabla}")))
                .fetch_one(&pool)
                .await;
        assert!(!matches!(n, Ok(1..)), "{tabla} visible sin empresa");
        // Ni con la condición explícita, ni pasando la fila a otra empresa.
        let ajena =
            format!("UPDATE {tabla} SET tenant_id = tenant_id WHERE tenant_id = '{TENANT_B}'");
        assert_eq!(sql(&pool, TENANT_A, &ajena).await.unwrap(), 0, "{tabla}");
        let mover = format!("UPDATE {tabla} SET tenant_id = '{TENANT_B}'");
        assert!(sql(&pool, TENANT_A, &mover).await.is_err(), "{tabla}");
    }
    let insertar = format!("INSERT INTO politica_descuento VALUES ('{TENANT_B}', 'cajero', 1)");
    let e = sql(&pool, TENANT_A, &insertar).await.unwrap_err();
    assert!(es_codigo(&e, CODIGO_SIN_PRIVILEGIO), "{e}");
    // La FK compuesta impide colgar un ítem propio de una lista ajena.
    let lista = filas(&pool, TENANT_B, "listas_precios", "1").await[0]["id"].clone();
    let x = Uuid::now_v7();
    let e = sql(
        &pool,
        TENANT_A,
        &format!(
        "INSERT INTO items_lista (id, tenant_id, lista_id, producto_id, producto_unidad_id, valor)
         VALUES ('{x}', '{TENANT_A}', '{}', '{x}', '{x}', 1)", lista.as_str().unwrap()
    ),
    )
    .await
    .unwrap_err();
    assert!(es_codigo(&e, "23503"), "{e}");
}

#[tokio::test]
async fn restricciones_y_privilegios() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    sembrar(&pool, TENANT_A).await;
    let lista = |nombre: &str, pred: bool, activo: bool| {
        format!(
            "INSERT INTO listas_precios (id, tenant_id, nombre, predeterminada, activo, vigente_desde) VALUES ('{}', '{TENANT_A}', '{nombre}', {pred}, {activo}, '2026-01-01')",
            Uuid::now_v7()
        )
    };
    for (que, texto, codigo) in [
        ("nombre repetido", lista("GENERAL", false, true), CODIGO_UNICO),
        ("dos predeterminadas (PRE-R1)", lista("Otra", true, true), CODIGO_UNICO),
        ("predeterminada inactiva", "UPDATE listas_precios SET activo = false".into(), "23514"),
        ("unidad repetida (PRE-R2)", "INSERT INTO items_lista (id, tenant_id, lista_id, producto_id, producto_unidad_id, valor) SELECT gen_random_uuid(), tenant_id, lista_id, producto_id, producto_unidad_id, 2 FROM items_lista".into(), CODIGO_UNICO),
        ("precio negativo", "UPDATE items_lista SET valor = -1".into(), "23514"),
        ("más del 100 %", "UPDATE promociones SET beneficio_valor = 101".into(), "23514"),
        ("tope mayor a 100", "UPDATE politica_descuento SET tope_porcentaje = 100.01".into(), "23514"),
        ("borrar listas", "DELETE FROM listas_precios".into(), CODIGO_SIN_PRIVILEGIO),
        ("borrar ítems", "DELETE FROM items_lista".into(), CODIGO_SIN_PRIVILEGIO),
        ("borrar promociones", "DELETE FROM promociones".into(), CODIGO_SIN_PRIVILEGIO),
        ("cambiar el ICBPER", "UPDATE montos_icbper SET monto = 0".into(), CODIGO_SIN_PRIVILEGIO),
        ("borrar el ICBPER", "DELETE FROM montos_icbper".into(), CODIGO_SIN_PRIVILEGIO),
    ] {
        let e = sql(&pool, TENANT_A, &texto).await.unwrap_err();
        assert!(es_codigo(&e, codigo), "{que}: {e}");
    }
    sql(&pool, TENANT_A, &lista("Mayorista", false, false))
        .await
        .unwrap();
}

/// `00008`: los productos con ISC 03 vuelven a la versión 0, en todas las
/// empresas, y la misma versión de Catálogo los completa (R517).
#[tokio::test]
async fn isc_03_replicado_sin_precio_sugerido() {
    let bd = postgres().await.bd().await;
    let hasta_7 = MIGRACIONES.iter().filter(|m| m.version < 8).cloned();
    bd.migrar(Some(&Migrator::with_migrations(hasta_7.collect())))
        .await;
    let pool = bd.pool_app().await;
    let producto = |t, version: i32, isc: Value| {
        evento("catalogo/ejemplos/ProductoActualizado", t, |v| {
            v["data"]["version"] = json!(version);
            v["data"]["isc"] = isc;
        })
    };
    let otro = Uuid::now_v7();
    for t in [TENANT_A, TENANT_B] {
        let viejo = json!({"sistema": "03", "tasa": "27.8"});
        aplicar(&pool, &Catalogo, &producto(t, 5, viejo)).await;
    }
    aplicar(
        &pool,
        &Catalogo,
        &producto(otro, 5, json!({"sistema": "01", "tasa": "10"})),
    )
    .await;

    bd.migrar(Some(&MIGRACIONES)).await;
    for (t, version) in [(TENANT_A, 0), (TENANT_B, 0), (otro, 5)] {
        let p = filas(&pool, t, "r_productos", "id").await;
        assert_eq!(p[0]["version"], version, "{t}");
    }
    let nuevo = json!({"sistema": "03", "tasa": "27.8", "precioSugerido": "37.00"});
    aplicar(&pool, &Catalogo, &producto(TENANT_A, 5, nuevo.clone())).await;
    let p = filas(&pool, TENANT_A, "r_productos", "id").await;
    assert_eq!((&p[0]["version"], &p[0]["isc"]), (&json!(5), &nuevo));
}

/// La migración carga lo mismo que `contratos/catalogos` (R436).
#[tokio::test]
async fn icbper_igual_al_catalogo() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let csv = fs::read_to_string(contratos().join("catalogos/icbper/montos.csv")).unwrap();
    let esperado: Vec<(String, String, Decimal)> = csv
        .lines()
        .skip(1)
        .map(|l| {
            let c: Vec<_> = l.split(',').collect();
            (c[0].into(), c[1].into(), c[2].parse().unwrap())
        })
        .collect();
    assert_eq!(esperado.len(), 5);
    let filas: Vec<(String, String, Decimal)> = sqlx::query_as(
        "SELECT vigente_desde::text, coalesce(vigente_hasta::text, ''), monto FROM montos_icbper ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(filas, esperado);
}

/// `SolicitarSnapshots` conoce todas las empresas, pero solo sus ids.
#[tokio::test]
async fn empresas_conocidas() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let conocidas = async |pool: &PgPool| -> Result<Vec<Uuid>, sqlx::Error> {
        sqlx::query_scalar("SELECT precios_tenants()")
            .fetch_all(pool)
            .await
    };
    assert!(conocidas(&pool).await.unwrap().is_empty());
    // Una por su lista y otra por la réplica de módulos.
    let lista = format!(
        "INSERT INTO listas_precios (id, tenant_id, nombre, vigente_desde) VALUES ('{}', '{TENANT_B}', 'L', '2026-01-01')",
        Uuid::now_v7()
    );
    sql(&pool, TENANT_B, &lista).await.unwrap();
    let e = evento(
        "organizacion/ejemplos/OrganizacionSnapshot",
        TENANT_A,
        |_| {},
    );
    aplicar(&pool, &Organizacion, &e).await;
    assert_eq!(conocidas(&pool).await.unwrap(), [TENANT_A, TENANT_B]);
    let e = conocidas(&bd.pool_relay().await).await.unwrap_err();
    assert!(es_codigo(&e, CODIGO_SIN_PRIVILEGIO), "{e}");
}

/// El job ve qué empresas tienen vigencias por anunciar, y nada más.
#[tokio::test]
async fn vigencias_pendientes() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    for t in [TENANT_A, TENANT_B] {
        sembrar(&pool, t).await; // promoción de enero de 2026, sin anunciar
    }
    let pendientes = async |pool: &PgPool, ahora: &str| -> Result<Vec<Uuid>, sqlx::Error> {
        sqlx::query_scalar("SELECT precios_vigencias_pendientes($1::text::timestamptz)")
            .bind(ahora.to_owned())
            .fetch_all(pool)
            .await
    };
    for (ahora, espera) in [
        ("2025-12-31T23:59:59Z", &[][..]),
        ("2026-01-01T00:00:00Z", &[TENANT_A, TENANT_B]),
        ("2026-02-01T00:00:00Z", &[]),
    ] {
        assert_eq!(pendientes(&pool, ahora).await.unwrap(), espera, "{ahora}");
    }
    let publicar = "UPDATE promociones SET publicada = true";
    sql(&pool, TENANT_A, publicar).await.unwrap();
    let p = pendientes(&pool, "2026-01-15T00:00:00Z").await.unwrap();
    assert_eq!(p, [TENANT_B]);
    let p = pendientes(&pool, "2026-03-01T00:00:00Z").await.unwrap();
    assert_eq!(p, [TENANT_A]);
    let e = pendientes(&bd.pool_relay().await, "2026-01-15T00:00:00Z")
        .await
        .unwrap_err();
    assert!(es_codigo(&e, CODIGO_SIN_PRIVILEGIO), "{e}");
}
