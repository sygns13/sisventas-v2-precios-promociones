//! Mismo token, JWKS y hora → mismo motivo y principal que `libs-go/auth`
//! (`contratos/fixtures/auth`, generados por Go).
#![allow(clippy::unwrap_used)]

use std::{sync::OnceLock, time::Duration};

use axum::{Json, Router, routing::get};
use serde::Deserialize;
use serde_json::{Value, json};
use sv_plataforma::auth::{Config, Politica, Principal, Verificador};
use time::{OffsetDateTime, serde::rfc3339};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Vectores {
    #[serde(rename = "descripcion")]
    _descripcion: String,
    issuer: String,
    audience: String,
    tolerancia_segundos: u64,
    algoritmos: Vec<String>,
    #[serde(with = "rfc3339")]
    ahora: OffsetDateTime,
    politica: String,
    jwks: Value,
    casos: Vec<Caso>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Caso {
    nombre: String,
    token: String,
    motivo: String,
    principal: Option<Value>,
}

static AHORA: OnceLock<OffsetDateTime> = OnceLock::new();

fn como_vector(p: &Principal) -> Value {
    json!({
        "sub": p.sub,
        "tenantId": p.tenant.map(|t| t.to_string()).unwrap_or_default(),
        "roles": p.roles,
        "email": p.email,
        "servicio": p.servicio,
        "cliente": p.cliente,
        "permisos": p.permisos,
        "expira": p.expira.unix_timestamp(),
    })
}

#[tokio::test]
async fn mismo_resultado_que_go() {
    let v: Vectores = serde_json::from_str(include_str!(
        "../../../contratos/fixtures/auth/verificacion.v1.json"
    ))
    .unwrap();
    AHORA.set(v.ahora).unwrap();
    let oyente = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/certs", oyente.local_addr().unwrap());
    let jwks = v.jwks;
    let rutas = Router::new().route("/certs", get(move || async move { Json(jwks) }));
    tokio::spawn(async move { axum::serve(oyente, rutas).await });

    let verificador = Verificador::nuevo(Config {
        audience: v.audience,
        tolerancia: Duration::from_secs(v.tolerancia_segundos),
        algoritmos: v.algoritmos,
        jwks_url: Some(url),
        reloj: || *AHORA.get().unwrap(),
        ..Config::nueva(&v.issuer, Politica::de_yaml(&v.politica).unwrap())
    })
    .await
    .unwrap();

    assert!(v.casos.len() >= 40, "solo {} casos", v.casos.len());
    let mut fallos = Vec::new();
    for c in v.casos {
        let r = verificador.verificar(&c.token).await;
        let motivo = r.as_ref().map_or_else(|e| e.motivo(), |_| "ok");
        if motivo != c.motivo {
            fallos.push(format!("{}: {motivo}, Go da {}", c.nombre, c.motivo));
        } else if r.ok().as_ref().map(como_vector) != c.principal {
            fallos.push(format!("{}: principal distinto", c.nombre));
        }
    }
    assert!(fallos.is_empty(), "{}", fallos.join("\n"));
}
