//! RLS, roles y migraciones contra PostgreSQL, y el kit de seguridad con datos:
//! IDOR y tenant en el cuerpo.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

mod comun;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    middleware::from_fn_with_state,
    routing::{get, post},
};
use comun::{bd, contar_productos, insertar_producto, tenant};
use http::{Method, Request, header};
use serde_json::{Value, json};
use sqlx::PgPool;
use sv_plataforma::{
    auth::{Permisos, Politica, Principal, Verificador, autenticar, exigir},
    datos::{self, CODIGO_SIN_PRIVILEGIO, TxTenant, es_codigo},
    testkit::{Bateria, IdpFalso, Resultado, TENANT_A, TENANT_B, llamada_http, postgres},
};
use tower::ServiceExt as _;
use uuid::Uuid;

#[tokio::test(flavor = "multi_thread")]
async fn rls_aisla_tenants_y_sin_tenant_no_hay_filas() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let (a, b) = (tenant(TENANT_A), tenant(TENANT_B));
    let id = Uuid::now_v7();
    insertar_producto(&pool, a, id, "de A").await;
    assert_eq!(contar_productos(&pool, a).await, 1);
    assert_eq!(contar_productos(&pool, b).await, 0);

    let mut tx = TxTenant::iniciar(&pool, b).await.unwrap();
    for sql in ["UPDATE productos SET nombre = 'x'", "DELETE FROM productos"] {
        let r = sqlx::query(sql).execute(&mut *tx).await.unwrap();
        assert_eq!(r.rows_affected(), 0, "{sql}");
    }
    let e = sqlx::query("INSERT INTO productos (tenant_id, id, nombre) VALUES ($1, $2, 'x')")
        .bind(TENANT_A)
        .bind(Uuid::now_v7())
        .execute(&mut *tx)
        .await
        .unwrap_err();
    assert!(es_codigo(&e, CODIGO_SIN_PRIVILEGIO), "{e}");
    drop(tx);

    // Conexiones que ya tuvieron tenant: fuera de TxTenant no se ve nada.
    for _ in 0..5 {
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM productos")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(n, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sin_confirmar_se_deshace() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let a = tenant(TENANT_A);
    for explicito in [true, false] {
        let mut tx = TxTenant::iniciar(&pool, a).await.unwrap();
        sqlx::query("INSERT INTO productos (tenant_id, id, nombre) VALUES ($1, $1, 'x')")
            .bind(TENANT_A)
            .execute(&mut *tx)
            .await
            .unwrap();
        if explicito {
            tx.revertir().await.unwrap();
        } else {
            drop(tx);
        }
        assert_eq!(contar_productos(&pool, a).await, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn privilegios_de_los_roles() {
    let bd = bd().await;
    let (app, relay) = (bd.pool_app().await, bd.pool_relay().await);
    for (pool, sql) in [
        (&app, "CREATE TABLE x (a int)"),
        (&app, "SELECT * FROM plataforma.sqlx_plataforma"),
        (&relay, "SELECT * FROM productos"),
        (&relay, "SELECT * FROM inbox"),
        (&relay, "SELECT respuesta FROM idempotencia"),
        (&relay, "INSERT INTO outbox (id) VALUES (gen_random_uuid())"),
    ] {
        let e = sqlx::query(sql).execute(pool).await.unwrap_err();
        assert!(es_codigo(&e, CODIGO_SIN_PRIVILEGIO), "{sql}: {e}");
    }
    let zona: String = sqlx::query_scalar("SHOW timezone")
        .fetch_one(&app)
        .await
        .unwrap();
    assert_eq!(zona, "UTC");
}

/// El esquema que deja `migrar` es el del DDL de `libs-go`: columnas, políticas
/// y permisos de las tres tablas.
#[tokio::test(flavor = "multi_thread")]
async fn migrar_en_paralelo_y_repetido() {
    let bd = postgres().await.bd().await;
    let (r1, r2) = tokio::join!(
        datos::migrar(&bd.owner, Some(&comun::MIGRACIONES)),
        datos::migrar(&bd.owner, Some(&comun::MIGRACIONES)),
    );
    r1.unwrap();
    r2.unwrap();
    datos::migrar(&bd.owner, None).await.unwrap();
    let pool = datos::abrir(&bd.owner, 1).await.unwrap();
    let tablas: Vec<String> = sqlx::query_scalar(
        "SELECT relname::text FROM pg_class WHERE relrowsecurity AND relforcerowsecurity ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(tablas, ["idempotencia", "inbox", "outbox", "productos"]);
}

#[tokio::test]
async fn abrir_sin_servidor_falla() {
    assert!(datos::abrir("no es un dsn", 1).await.is_err());
    assert!(
        datos::abrir("postgres://x:x@127.0.0.1:1/x", 1)
            .await
            .is_err()
    );
}

async fn crear(State(pool): State<PgPool>, p: Principal, Json(v): Json<Value>) -> StatusCode {
    let id = Uuid::now_v7();
    // El tenant del cuerpo se ignora: solo cuenta el del token (IDN-R2).
    insertar_producto(
        &pool,
        p.empresa().unwrap(),
        id,
        v["nombre"].as_str().unwrap(),
    )
    .await;
    StatusCode::CREATED
}

async fn ver(State(pool): State<PgPool>, p: Principal, Path(id): Path<Uuid>) -> StatusCode {
    let mut tx = TxTenant::iniciar(&pool, p.empresa().unwrap())
        .await
        .unwrap();
    // Sin filtro de tenant a propósito: la barrera es RLS.
    let fila = sqlx::query("SELECT 1 FROM productos WHERE id = $1")
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .unwrap();
    fila.map_or(StatusCode::NOT_FOUND, |_| StatusCode::OK)
}

#[tokio::test(flavor = "multi_thread")]
async fn kit_de_seguridad_idor_y_tenant_en_el_cuerpo() {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let idp = IdpFalso::iniciar().await;
    let politica =
        Politica::de_yaml("roles: {empresa-admin: [precios:editar], vendedor: []}").unwrap();
    let v = Verificador::nuevo(idp.config(politica)).await.unwrap();
    let app = Router::new()
        .route("/productos", post(crear))
        .route("/productos/{id}", get(ver))
        .route_layer(from_fn_with_state(Permisos(&["precios:editar"]), exigir))
        .route_layer(from_fn_with_state(v, autenticar))
        .with_state(pool.clone());
    let bateria = Bateria {
        idp: &idp,
        valido: idp.usuario(TENANT_A, &["empresa-admin"]),
        sin_permiso: Some(idp.usuario(TENANT_A, &["vendedor"])),
    };

    let (a, b) = (tenant(TENANT_A), tenant(TENANT_B));
    let id = Uuid::now_v7();
    insertar_producto(&pool, a, id, "de A").await;
    let pedir = |token: String| {
        let r = Request::get(format!("/productos/{id}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("X-Tenant-Id", TENANT_A.to_string())
            .body(axum::body::Body::empty())
            .unwrap();
        let app = app.clone();
        async move { app.oneshot(r).await.unwrap().status() }
    };
    assert_eq!(pedir(idp.firmar(&bateria.valido)).await, StatusCode::OK);
    // IDOR: B conoce el id de A (y hasta manda X-Tenant-Id de A).
    let ajeno = bateria.token_de_otra_empresa();
    assert_eq!(pedir(ajeno.clone()).await, StatusCode::NOT_FOUND);

    // Tenant en el cuerpo: B intenta escribir en A; la fila queda en B.
    let cuerpo = json!({"nombre": "x", "tenantId": TENANT_A, "tenant_id": TENANT_A});
    let r = llamada_http(
        &app,
        Method::POST,
        "/productos",
        &ajeno,
        Some(cuerpo.clone()),
    )
    .await;
    assert_eq!(r, Resultado::Aceptado);
    assert_eq!(contar_productos(&pool, a).await, 1);
    assert_eq!(contar_productos(&pool, b).await, 1);

    bateria
        .ejecutar(|t| {
            let (app, cuerpo) = (app.clone(), cuerpo.clone());
            async move { llamada_http(&app, Method::POST, "/productos", &t, Some(cuerpo)).await }
        })
        .await;
}
