//! Token de servicio saliente (`client_credentials`) y *span* por petición.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router, body::Body, http::StatusCode, response::IntoResponse, routing::get, routing::post,
};
use futures_util::future::join_all;
use http::{HeaderMap, Request, header};
use serde_json::json;
use sv_plataforma::{
    auth::{ConfigServicio, ErrorToken, FuenteToken},
    config::Entorno,
    peticion::CapaTraza,
};
use tower::ServiceExt as _;

/// `svc-precios:secreto` en Basic.
const BASIC: &str = "Basic c3ZjLXByZWNpb3M6c2VjcmV0bw==";

/// IdP que cuenta los pedidos y da `token-<n>` con `expires_in`.
async fn idp(expires_in: u64) -> (String, Arc<AtomicU64>) {
    let n = Arc::new(AtomicU64::new(0));
    let cuenta = Arc::clone(&n);
    let app = Router::new().route(
        "/token",
        post(move |h: HeaderMap, cuerpo: String| async move {
            if h.get(header::AUTHORIZATION).is_none_or(|v| v != BASIC)
                || cuerpo != "grant_type=client_credentials"
            {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            let i = cuenta.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            Json(json!({"access_token": format!("token-{i}"), "expires_in": expires_in}))
                .into_response()
        }),
    );
    let oyente = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/token", oyente.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(oyente, app).await.unwrap() });
    (url, n)
}

fn config(url: &str, secreto: &str) -> ConfigServicio {
    ConfigServicio::desde_entorno(Entorno::con_busqueda("SV_IDP", |v| {
        Some(match v {
            "SV_IDP_TOKEN_URL" => url.to_owned(),
            "SV_IDP_CLIENT_ID" => "svc-precios".to_owned(),
            "SV_IDP_CLIENT_SECRET" => secreto.to_owned(),
            _ => return None,
        })
    }))
    .unwrap()
}

#[tokio::test]
async fn pedidos_simultaneos_comparten_el_token() {
    let (url, n) = idp(600).await;
    let f = FuenteToken::nueva(config(&url, "secreto")).unwrap();
    for t in join_all((0..20).map(|_| f.token())).await {
        assert_eq!(t.unwrap(), "token-0");
    }
    assert_eq!(n.load(Ordering::SeqCst), 1);
    let p = f.peticion(()).await.unwrap();
    let m = p.metadata().get("authorization").unwrap();
    assert_eq!(m.to_str().unwrap(), "Bearer token-0");
    assert!(m.is_sensitive());
}

/// Con menos vida que el margen (60 s) se pide otro cada vez.
#[tokio::test]
async fn un_token_por_vencer_se_renueva() {
    let (url, _) = idp(30).await;
    let f = FuenteToken::nueva(config(&url, "secreto")).unwrap();
    assert_eq!(f.token().await.unwrap(), "token-0");
    assert_eq!(f.token().await.unwrap(), "token-1");
}

#[tokio::test]
async fn los_fallos_no_muestran_el_secreto() {
    let (url, _) = idp(600).await;
    let mal = config(&url, "clave-equivocada");
    assert!(!format!("{mal:?}").contains("clave-equivocada"));
    let e = FuenteToken::nueva(mal).unwrap().token().await.unwrap_err();
    assert!(matches!(e, ErrorToken::Rechazado(401)), "{e}");

    let caido = config("http://127.0.0.1:1/token", "secreto");
    let e = FuenteToken::nueva(caido)
        .unwrap()
        .token()
        .await
        .unwrap_err();
    assert!(matches!(e, ErrorToken::Idp(_)), "{e}");
    assert!(!format!("{e:?}").contains("secreto"));

    let e = ConfigServicio::desde_entorno(Entorno::con_busqueda("SV_IDP", |_| None)).unwrap_err();
    assert_eq!(
        e.faltan,
        [
            "SV_IDP_CLIENT_ID",
            "SV_IDP_CLIENT_SECRET",
            "SV_IDP_TOKEN_URL"
        ]
    );
}

#[tokio::test]
async fn la_capa_de_traza_no_altera_la_respuesta() {
    let app = Router::new()
        .route("/x", get(|| async { StatusCode::CREATED }))
        .route("/health/live", get(|| async { "ok" }))
        .layer(CapaTraza::nueva("http"));
    for (ruta, traza, espera) in [
        (
            "/x",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            201,
        ),
        ("/x", "basura", 201),
        ("/health/live", "", 200),
    ] {
        let r = Request::get(ruta)
            .header("traceparent", traza)
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(r).await.unwrap().status(),
            espera,
            "{ruta}"
        );
    }
}
