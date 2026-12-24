//! `Idempotency-Key`: los mismos casos que `libs-go/idem`.
#![allow(clippy::unwrap_used, clippy::panic)]

mod comun;

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderMap, StatusCode, header},
    middleware::{Next, from_fn, from_fn_with_state},
    response::IntoResponse,
    routing::post,
};
use comun::{bd, tenant};
use futures_util::future::join_all;
use sqlx::PgPool;
use sv_plataforma::{
    auth::Principal,
    datos::TxTenant,
    idem::{CABECERA, CABECERA_REPETIDA, idempotencia},
    testkit::{Bd, TENANT_A, TENANT_B},
};
use time::OffsetDateTime;
use tokio::sync::Notify;
use tower::ServiceExt as _;
use uuid::Uuid;

struct App {
    rutas: Router,
    pool: PgPool,
    n: Arc<AtomicU32>,
    seguir: Arc<Notify>,
    _bd: Bd,
}

struct Respuesta {
    estado: StatusCode,
    cabeceras: HeaderMap,
    cuerpo: Vec<u8>,
}

impl Respuesta {
    fn repetida(&self) -> bool {
        self.cabeceras
            .get(CABECERA_REPETIDA)
            .is_some_and(|v| v == "true")
    }
}

/// El tenant sale de `x-tenant`, en lugar de la autenticación.
async fn con_principal(mut req: Request, next: Next) -> axum::response::Response {
    let t = req.headers().get("x-tenant").and_then(|h| h.to_str().ok());
    if let Some(t) = t.and_then(|t| Uuid::parse_str(t).ok()) {
        let p = Principal {
            sub: "u".into(),
            tenant: Some(tenant(t)),
            roles: vec![],
            email: String::new(),
            servicio: false,
            cliente: String::new(),
            permisos: vec![],
            expira: OffsetDateTime::now_utc(),
        };
        req.extensions_mut().insert(p);
    }
    next.run(req).await
}

async fn app() -> App {
    let bd = bd().await;
    let pool = bd.pool_app().await;
    let (n, seguir) = (Arc::new(AtomicU32::new(0)), Arc::new(Notify::new()));
    let contar = {
        let n = Arc::clone(&n);
        move || n.fetch_add(1, SeqCst) + 1
    };
    let (c1, c2, c3, c4, c5, c6) = (
        contar.clone(),
        contar.clone(),
        contar.clone(),
        contar.clone(),
        contar.clone(),
        contar,
    );
    let espera = Arc::clone(&seguir);
    let rutas = Router::new()
        .route(
            "/cosas",
            post(|cuerpo: String| async move {
                let n = c1();
                (
                    StatusCode::CREATED,
                    [
                        (header::LOCATION, format!("/cosas/{n}")),
                        (header::ETAG, "\"1\"".into()),
                        ("x-efimera".parse().unwrap(), n.to_string()),
                    ],
                    format!("{n}:{cuerpo}"),
                )
            }),
        )
        .route(
            "/conflicto",
            post(|| async move {
                c2();
                (StatusCode::CONFLICT, "el total cambió")
            }),
        )
        .route(
            "/falla",
            post(|| async move {
                c3();
                StatusCode::BAD_GATEWAY
            }),
        )
        .route(
            "/panico",
            post(|| async move {
                c4();
                if true {
                    panic!("boom");
                }
            }),
        )
        .route(
            "/grande",
            post(|| async move {
                c5();
                (
                    StatusCode::CREATED,
                    [(header::LOCATION, "/grandes/1")],
                    vec![b'x'; (1 << 20) + 1],
                )
                    .into_response()
            }),
        )
        .route(
            "/lento",
            post(|| async move {
                c6();
                espera.notified().await;
                StatusCode::ACCEPTED
            }),
        )
        .layer(from_fn_with_state(pool.clone(), idempotencia))
        .layer(from_fn(con_principal));
    App {
        rutas,
        pool,
        n,
        seguir,
        _bd: bd,
    }
}

impl App {
    async fn post(&self, ruta: &str, clave: &str, cuerpo: &str, t: Uuid) -> Respuesta {
        let mut r = Request::post(ruta);
        if !clave.is_empty() {
            r = r.header(CABECERA, clave.as_bytes());
        }
        if !t.is_nil() {
            r = r.header("x-tenant", t.to_string());
        }
        let r = r.body(Body::from(cuerpo.to_owned())).unwrap();
        let r = self.rutas.clone().oneshot(r).await.unwrap();
        Respuesta {
            estado: r.status(),
            cabeceras: r.headers().clone(),
            cuerpo: to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec(),
        }
    }

    fn ejecuciones(&self) -> u32 {
        self.n.load(SeqCst)
    }
}

fn clave() -> String {
    Uuid::now_v7().to_string()
}

#[tokio::test]
async fn repite_la_respuesta() {
    let (a, k) = (app().await, clave());
    let r1 = a.post("/cosas", &k, "{}", TENANT_A).await;
    let r2 = a.post("/cosas", &k, "{}", TENANT_A).await;
    assert_eq!(r1.estado, StatusCode::CREATED);
    assert_eq!((r2.estado, &r2.cuerpo), (r1.estado, &r1.cuerpo));
    for c in [header::LOCATION, header::ETAG, header::CONTENT_TYPE] {
        assert_eq!(r2.cabeceras.get(&c), r1.cabeceras.get(&c), "{c}");
        assert!(r1.cabeceras.contains_key(&c), "{c}");
    }
    assert!(!r1.repetida() && r2.repetida());
    assert!(!r2.cabeceras.contains_key("x-efimera"));
    // Entre comillas es la misma clave.
    let r3 = a.post("/cosas", &format!("\"{k}\""), "{}", TENANT_A).await;
    assert_eq!(r3.cuerpo, r1.cuerpo);
    assert_eq!(a.ejecuciones(), 1);
    // Los 4xx también se guardan.
    let k = clave();
    for repetida in [false, true] {
        let r = a.post("/conflicto", &k, "", TENANT_A).await;
        assert_eq!((r.estado, r.repetida()), (StatusCode::CONFLICT, repetida));
    }
    assert_eq!(a.ejecuciones(), 2);
}

#[tokio::test]
async fn claves_invalidas_y_otra_peticion() {
    let a = app().await;
    for k in ["", &"x".repeat(256), "con\ttab", "ñandú", "\"\""] {
        let r = a.post("/cosas", k, "{}", TENANT_A).await;
        assert_eq!(r.estado, StatusCode::BAD_REQUEST, "{k:?}");
    }
    let sin_empresa = a.post("/cosas", &clave(), "{}", Uuid::nil()).await;
    assert_eq!(sin_empresa.estado, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(a.ejecuciones(), 0);

    let k = clave();
    a.post("/cosas", &k, "1", TENANT_A).await;
    for (ruta, cuerpo) in [("/cosas", "2"), ("/conflicto", "1"), ("/cosas?x=1", "1")] {
        let r = a.post(ruta, &k, cuerpo, TENANT_A).await;
        assert_eq!(
            r.estado,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{ruta} {cuerpo}"
        );
    }
    assert_eq!(a.ejecuciones(), 1);
    // La clave es de cada empresa.
    let r = a.post("/cosas", &k, "1", TENANT_B).await;
    assert_eq!((r.estado, r.repetida()), (StatusCode::CREATED, false));
    assert_eq!(a.ejecuciones(), 2);
}

#[tokio::test]
async fn cuerpos_grandes() {
    let (a, k) = (app().await, clave());
    let r = a
        .post("/cosas", &k, &"x".repeat((1 << 20) + 1), TENANT_A)
        .await;
    assert_eq!(r.estado, StatusCode::PAYLOAD_TOO_LARGE);
    // El 413 no reservó la clave.
    let r = a.post("/cosas", &k, "{}", TENANT_A).await;
    assert_eq!((r.estado, r.repetida()), (StatusCode::CREATED, false));
    // Una respuesta grande se guarda sin cuerpo.
    let k = clave();
    let r1 = a.post("/grande", &k, "", TENANT_A).await;
    assert_eq!(r1.cuerpo.len(), (1 << 20) + 1);
    let r2 = a.post("/grande", &k, "", TENANT_A).await;
    assert_eq!((r2.estado, r2.repetida()), (StatusCode::CREATED, true));
    assert!(r2.cuerpo.is_empty() && !r2.cabeceras.contains_key(header::CONTENT_TYPE));
    assert_eq!(r2.cabeceras.get(header::LOCATION).unwrap(), "/grandes/1");
    assert_eq!(a.ejecuciones(), 2);
}

#[tokio::test]
async fn un_fallo_libera_la_clave() {
    let a = app().await;
    for (ruta, n) in [("/falla", 2), ("/panico", 4)] {
        let k = clave();
        for _ in 0..2 {
            let r = a.post(ruta, &k, "", TENANT_A).await;
            assert!(r.estado.is_server_error() && !r.repetida(), "{ruta}");
        }
        assert_eq!(a.ejecuciones(), n, "{ruta}");
    }
}

/// En curso → 409. Si el cliente se va, el comando termina y se guarda.
#[tokio::test]
async fn en_curso_y_cliente_desconectado() {
    let (a, k) = (app().await, clave());
    let corte = tokio::time::timeout(
        Duration::from_millis(500),
        a.post("/lento", &k, "", TENANT_A),
    );
    assert!(corte.await.is_err());
    assert_eq!(a.ejecuciones(), 1);
    let r = a.post("/lento", &k, "", TENANT_A).await;
    assert_eq!(r.estado, StatusCode::CONFLICT);
    a.seguir.notify_one();
    comun::hasta("respuesta guardada", || async {
        let r = a.post("/lento", &k, "", TENANT_A).await;
        r.estado == StatusCode::ACCEPTED && r.repetida()
    })
    .await;
    assert_eq!(a.ejecuciones(), 1);
}

#[tokio::test]
async fn clave_vencida() {
    let (a, k) = (app().await, clave());
    a.post("/cosas", &k, "1", TENANT_A).await;
    let mut tx = TxTenant::iniciar(&a.pool, tenant(TENANT_A)).await.unwrap();
    sqlx::query("UPDATE idempotencia SET creado_en = now() - interval '25 hours'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.confirmar().await.unwrap();
    let r = a.post("/cosas", &k, "2", TENANT_A).await;
    assert_eq!((r.estado, r.repetida()), (StatusCode::CREATED, false));
    assert_eq!(a.ejecuciones(), 2);
}

#[tokio::test]
async fn reintentos_simultaneos() {
    let (a, k) = (app().await, clave());
    let rs = join_all((0..10).map(|_| a.post("/cosas", &k, "{}", TENANT_A))).await;
    assert_eq!(a.ejecuciones(), 1);
    assert!(
        rs.iter()
            .all(|r| matches!(r.estado, StatusCode::CREATED | StatusCode::CONFLICT))
    );
}
