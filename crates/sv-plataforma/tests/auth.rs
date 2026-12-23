//! JWKS, capas HTTP y gRPC, y la batería de seguridad sobre un endpoint de cada
//! transporte. No requiere Docker.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

mod comun;

use std::{convert::Infallible, time::Duration};

use axum::{Router, middleware::from_fn_with_state, routing::post};
use comun::hasta;
use http::{Method, Request, StatusCode, header};
use serde_json::{Value, json};
use sv_plataforma::{
    auth::{
        CapaGrpc, Config, ErrorAuth, Permisos, Politica, Principal, Verificador, autenticar,
        exigir, tenant_de_servicio,
    },
    config::Entorno,
    salud,
    testkit::{Alg, Bateria, IdpFalso, Resultado, TENANT_A, TENANT_B, llamada_http},
};
use tonic::{Code, Status};
use tower::{Layer as _, ServiceExt as _, service_fn};
use uuid::Uuid;

fn politica() -> Politica {
    Politica::de_yaml(
        "roles:\n  empresa-admin: [precios:leer, precios:editar]\n  vendedor: [precios:leer]\nservicios:\n  svc-ventas: [precios:cotizar]\n",
    )
    .unwrap()
}

async fn verificador(idp: &IdpFalso) -> Verificador {
    Verificador::nuevo(idp.config(politica())).await.unwrap()
}

fn app(v: Verificador) -> Router {
    Router::new()
        .route("/listas", post(|p: Principal| async move { p.sub }))
        .route_layer(from_fn_with_state(Permisos(&["precios:editar"]), exigir))
        .route_layer(from_fn_with_state(v, autenticar))
}

#[tokio::test]
async fn bateria_http() {
    let idp = IdpFalso::iniciar().await;
    let app = app(verificador(&idp).await);
    Bateria {
        idp: &idp,
        valido: idp.usuario(TENANT_A, &["empresa-admin"]),
        sin_permiso: Some(idp.usuario(TENANT_A, &["vendedor"])),
    }
    .ejecutar(|t| {
        let app = app.clone();
        async move { llamada_http(&app, Method::POST, "/listas", &t, None).await }
    })
    .await;
}

/// Llama por la capa gRPC a un manejador que pide `precios:cotizar` y tenant explícito.
async fn cotizar(v: &Verificador, token: &str) -> Code {
    let manejador = service_fn(|req: Request<()>| async move {
        let r = req
            .extensions()
            .get::<Principal>()
            .ok_or(ErrorAuth::SinPrincipal)
            .and_then(|p| {
                p.autorizar(&["precios:cotizar"])?;
                tenant_de_servicio(p, TENANT_B)
            });
        Ok::<_, Infallible>(match r {
            Ok(_) => http::Response::new(String::new()),
            Err(e) => Status::from(e).into_http(),
        })
    });
    let mut req = Request::new(());
    if !token.is_empty() {
        req.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
    }
    let r = CapaGrpc::nueva(v.clone())
        .layer(manejador)
        .oneshot(req)
        .await
        .unwrap();
    Status::from_header_map(r.headers()).map_or(Code::Ok, |s| s.code())
}

#[tokio::test]
async fn bateria_grpc() {
    let idp = IdpFalso::iniciar().await;
    let v = verificador(&idp).await;
    Bateria {
        idp: &idp,
        valido: idp.servicio("svc-ventas"),
        sin_permiso: Some(idp.servicio("svc-otro")),
    }
    .ejecutar(|t| {
        let v = v.clone();
        async move {
            match cotizar(&v, &t).await {
                Code::Ok => Resultado::Aceptado,
                Code::Unauthenticated => Resultado::NoAutenticado,
                Code::PermissionDenied => Resultado::Prohibido,
                _ => Resultado::ErrorServidor,
            }
        }
    })
    .await;
}

#[tokio::test]
async fn un_usuario_no_elige_tenant_por_parametro() {
    let idp = IdpFalso::iniciar().await;
    let v = verificador(&idp).await;
    let p = |c| {
        let (v, t) = (v.clone(), idp.firmar(&c));
        async move { v.verificar(&t).await.unwrap() }
    };
    let usuario = p(idp.usuario(TENANT_A, &["empresa-admin"])).await;
    assert_eq!(
        tenant_de_servicio(&usuario, TENANT_B),
        Err(ErrorAuth::NoServicio)
    );
    let servicio = p(idp.servicio("svc-ventas")).await;
    assert!(tenant_de_servicio(&servicio, TENANT_B).is_ok());
    assert!(matches!(
        tenant_de_servicio(&servicio, Uuid::nil()),
        Err(ErrorAuth::Tenant(_))
    ));
    assert_eq!(servicio.empresa(), Err(ErrorAuth::SinEmpresa));
}

async fn cuerpo(r: axum::response::Response) -> Value {
    serde_json::from_slice(&axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap()).unwrap()
}

#[tokio::test]
async fn respuestas_rfc_9457() {
    let idp = IdpFalso::iniciar().await;
    let app = app(verificador(&idp).await);
    let pedir = |token: String| {
        let app = app.clone();
        async move {
            let r = Request::post("/listas")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header("X-Tenant-Id", TENANT_B.to_string())
                .body(axum::body::Body::empty())
                .unwrap();
            app.oneshot(r).await.unwrap()
        }
    };
    let c = idp.usuario(TENANT_A, &["empresa-admin"]);
    assert_eq!(pedir(idp.firmar(&c)).await.status(), StatusCode::OK);

    let r = pedir(idp.firmar(&c.con_fecha("exp", -60))).await;
    assert_eq!(
        r.headers()[header::CONTENT_TYPE],
        "application/problem+json"
    );
    let desafio = r.headers()[header::WWW_AUTHENTICATE].to_str().unwrap();
    assert!(desafio.contains("token vencido"), "{desafio}");
    assert_eq!(
        cuerpo(r).await,
        json!({"type": "about:blank", "title": "Unauthorized", "status": 401,
               "detail": "El token venció.", "instance": "/listas"})
    );
    let r = pedir(idp.firmar(&idp.usuario(TENANT_A, &["vendedor"]))).await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        cuerpo(r).await["detail"],
        "No tiene permiso para esta operación."
    );
}

#[tokio::test]
async fn sin_jwks_503_y_se_recupera_solo() {
    let idp = IdpFalso::iniciar().await;
    idp.caer(true);
    let v = Verificador::nuevo(Config {
        refresco_min: Duration::from_millis(200),
        ..idp.config(politica())
    })
    .await
    .unwrap();
    let salud = salud::rutas::<()>(vec![v.chequeo()], Duration::from_secs(1));
    let listo = || {
        let r = Request::get("/health/ready")
            .body(axum::body::Body::empty())
            .unwrap();
        let salud = salud.clone();
        async move { salud.oneshot(r).await.unwrap() }
    };
    let r = listo().await;
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(cuerpo(r).await["checks"], json!({"jwks": "fallo"}));

    let token = idp.firmar(&idp.usuario(TENANT_A, &["empresa-admin"]));
    let r = Request::post("/listas")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(axum::body::Body::empty())
        .unwrap();
    let r = app(v.clone()).oneshot(r).await.unwrap();
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.headers()[header::RETRY_AFTER], "30");
    let servicio = idp.firmar(&idp.servicio("svc-ventas"));
    assert_eq!(cotizar(&v, &servicio).await, Code::Unavailable);

    idp.caer(false);
    // Sin peticiones: lo recarga el bucle en segundo plano.
    hasta("listo", || async {
        listo().await.status() == StatusCode::OK
    })
    .await;
    assert!(v.verificar(&token).await.is_ok());

    // Con el IdP otra vez caído, sigue con la caché.
    idp.caer(true);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(matches!(
        v.verificar(&idp.firmar_no_publicada(&idp.plataforma()))
            .await,
        Err(ErrorAuth::KidDesconocido(_))
    ));
    assert!(v.verificar(&token).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn kid_desconocido_una_descarga_y_limite_de_frecuencia() {
    let idp = IdpFalso::iniciar().await;
    let v = Verificador::nuevo(Config {
        refresco_min: Duration::from_millis(500),
        ..idp.config(politica())
    })
    .await
    .unwrap();
    assert_eq!(idp.peticiones_jwks(), 1);
    let ajeno = idp.firmar_no_publicada(&idp.plataforma());
    assert!(v.verificar(&ajeno).await.is_err());
    assert_eq!(idp.peticiones_jwks(), 1, "limitado por refresco_min");

    tokio::time::sleep(Duration::from_millis(550)).await;
    idp.rotar(Alg::Es256);
    let nuevo = idp.firmar(&idp.usuario(TENANT_A, &[]));
    let tareas: Vec<_> = (0..50)
        .map(|_| {
            let (v, t) = (v.clone(), nuevo.clone());
            tokio::spawn(async move { v.verificar(&t).await.is_ok() })
        })
        .collect();
    for t in tareas {
        assert!(t.await.unwrap(), "todas esperan la misma descarga");
    }
    assert_eq!(idp.peticiones_jwks(), 2);
}

#[tokio::test]
async fn clave_retirada_deja_de_valer_tras_el_refresco() {
    let idp = IdpFalso::iniciar().await;
    let v = Verificador::nuevo(Config {
        refresco: Duration::from_millis(100),
        ..idp.config(politica())
    })
    .await
    .unwrap();
    let viejo = idp.firmar(&idp.plataforma());
    assert!(v.verificar(&viejo).await.is_ok());
    idp.rotar(Alg::Rs256);
    idp.retirar_anteriores();
    hasta("clave retirada", || async {
        v.verificar(&viejo).await.is_err()
    })
    .await;
}

#[tokio::test]
async fn configuracion() {
    let mut c = Config::nueva("https://idp.test", Politica::default());
    c.algoritmos = vec!["HS256".into()];
    assert!(Verificador::nuevo(c).await.is_err(), "HS* nunca");
    assert!(
        Verificador::nuevo(Config::nueva("", Politica::default()))
            .await
            .is_err()
    );

    let vars = |v: &str| match v {
        "SV_IDP_ISSUER" => Some("https://idp.test".to_owned()),
        "SV_IDP_LEEWAY" => Some("5s".to_owned()),
        "SV_IDP_ALGS" => Some("ES256".to_owned()),
        _ => None,
    };
    let c =
        Config::desde_entorno(Entorno::con_busqueda("SV_IDP", vars), Politica::default()).unwrap();
    assert_eq!(c.tolerancia, Duration::from_secs(5));
    assert_eq!(c.algoritmos, ["ES256"]);
    assert_eq!(c.audience, "sisventas-api");
    let vacio = Entorno::con_busqueda("SV_IDP", |_| None);
    assert!(Config::desde_entorno(vacio, Politica::default()).is_err());
}

#[tokio::test]
async fn discovery_con_otro_issuer_se_rechaza() {
    let idp = IdpFalso::iniciar().await;
    // El documento trae el issuer sin la barra final.
    let c = Config {
        issuer: format!("{}/", idp.issuer()),
        ..idp.config(politica())
    };
    let v = Verificador::nuevo(c.clone()).await.unwrap();
    let t = idp.firmar(&idp.plataforma());
    assert_eq!(v.verificar(&t).await, Err(ErrorAuth::Jwks));
    // Con la URL interna del JWKS no hay discovery, pero iss se valida igual.
    let v = Verificador::nuevo(Config {
        jwks_url: Some(idp.jwks_url()),
        ..c
    })
    .await
    .unwrap();
    assert!(matches!(v.verificar(&t).await, Err(ErrorAuth::Issuer(_))));
}
