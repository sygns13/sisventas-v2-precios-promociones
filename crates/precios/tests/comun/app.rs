//! Servicio HTTP sobre PostgreSQL, con las réplicas de los ejemplos del
//! contrato y un Catálogo falso.

use std::sync::Arc;

use axum::{
    Router,
    body::{Body, to_bytes},
};
use http::{HeaderMap, Request, StatusCode, header};
use precios::{
    replicas::{Catalogo, Organizacion},
    servicio::rutas,
};
use serde_json::Value;
use sqlx::PgPool;
use sv_plataforma::{
    auth::Verificador,
    tenant::TenantId,
    testkit::{Bd, IdpFalso, TENANT_A, TENANT_B},
};
use tower::ServiceExt as _;
use uuid::{Uuid, uuid};

use super::{
    aplicar, bd,
    catalogo::{CatalogoFalso, remotos},
    evento,
};

// Datos de los ejemplos del contrato.
pub const PAPEL: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0001");
pub const PAQUETE: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0101");
pub const CAJA: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0102");
pub const CERVEZA: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0002");
pub const BOTELLA: Uuid = uuid!("01938f00-0000-7000-8000-0000000d0201");
pub const PRINCIPAL: Uuid = uuid!("01938f00-0000-7000-8000-0000000a0000");
pub const NORTE: Uuid = uuid!("01938f00-0000-7000-8000-0000000a0001");

pub struct App {
    pub rutas: Router,
    pub pool: PgPool,
    pub idp: IdpFalso,
    pub catalogo: CatalogoFalso,
    bd: Bd,
}

pub struct R {
    pub estado: StatusCode,
    pub cabeceras: HeaderMap,
    pub v: Value,
    pub texto: String,
}

/// Servicio con las réplicas de los ejemplos en las dos empresas.
pub async fn app() -> App {
    let catalogo = CatalogoFalso::default();
    let url = catalogo.iniciar().await;
    app_con(catalogo, &url).await
}

pub async fn app_con(catalogo: CatalogoFalso, url: &str) -> App {
    let (bd, idp) = (bd().await, IdpFalso::iniciar().await);
    let pool = bd.pool_app().await;
    for t in [TENANT_A, TENANT_B] {
        let e = evento("catalogo/ejemplos/CatalogoSnapshot", t, |_| {});
        aplicar(&pool, &Catalogo, &e).await;
        let e = evento("organizacion/ejemplos/OrganizacionSnapshot", t, |_| {});
        aplicar(&pool, &Organizacion, &e).await;
    }
    let v = Verificador::nuevo(idp.config(precios::politica().unwrap()))
        .await
        .unwrap();
    App {
        rutas: rutas(&pool, v, Arc::new(remotos(url).await), vec![]),
        pool,
        idp,
        catalogo,
        bd,
    }
}

impl App {
    /// Pool de una conexión para `CacheCondiciones::escuchar`.
    pub async fn pool_de_avisos(&self) -> PgPool {
        sv_plataforma::datos::abrir(&self.bd.app, 1).await.unwrap()
    }

    pub async fn pedir(
        &self,
        t: Uuid,
        m: &str,
        ruta: &str,
        cabeceras: &[(&str, &str)],
        cuerpo: Option<Value>,
    ) -> R {
        let token = self.idp.firmar(&self.idp.usuario(t, &["empresa-admin"]));
        let mut r = Request::builder()
            .method(m)
            .uri(format!("/api/precios{ruta}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"));
        for (k, v) in cabeceras {
            r = r.header(*k, *v);
        }
        let cuerpo = cuerpo.map_or_else(Body::empty, |v| Body::from(v.to_string()));
        let r = self
            .rutas
            .clone()
            .oneshot(r.body(cuerpo).unwrap())
            .await
            .unwrap();
        let (estado, cabeceras) = (r.status(), r.headers().clone());
        let texto = to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec();
        let texto = String::from_utf8(texto).unwrap();
        R {
            estado,
            cabeceras,
            v: serde_json::from_str(&texto).unwrap_or_default(),
            texto,
        }
    }
}

pub fn tenant(t: Uuid) -> TenantId {
    TenantId::try_from(t).unwrap()
}

/// Campos con error de un 422.
pub fn campos(r: &R) -> Vec<String> {
    assert_eq!(r.estado, StatusCode::UNPROCESSABLE_ENTITY, "{}", r.texto);
    assert_eq!(r.v["title"], "Datos inválidos");
    let e = r.v["errors"].as_object().unwrap();
    assert!(e.values().all(|m| m[0].is_string()));
    e.keys().cloned().collect()
}
