//! REST de listas, promociones, política de descuento y simulador
//! (`contratos/openapi/precios.v1.yaml`, design §3.2).

use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Request, State, rejection::BytesRejection},
    http::{HeaderMap, StatusCode, header},
    middleware::from_fn_with_state,
    response::{IntoResponse, Response},
    routing::{MethodRouter, any, delete, get, post, put},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sqlx::PgPool;
use sv_plataforma::{
    auth::{Permisos, Principal, exigir},
    idem::idempotencia,
    problema::Problema,
};
use tokio::time::timeout;
use uuid::Uuid;

use crate::{
    cotizacion::Cotizador,
    descuentos,
    error::Error,
    listas::{self, Autor, ListaDatos},
    promociones::{self, PromocionDatos, Reloj},
    remotos::Remotos,
    simulador,
};

/// Prefijo de las rutas detrás de Traefik.
const PREFIJO: &str = "/api/precios";
const LEER: Permisos = Permisos(&["precios:leer"]);
const EDITAR: Permisos = Permisos(&["precios:editar"]);
/// Un lote de 1000 ítems ocupa unos 170 KB.
const MAX_CUERPO: usize = 1 << 20;
/// Límite de cada comando, con la consulta a Catálogo.
const LIMITE: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct Estado {
    pool: PgPool,
    remotos: Arc<Remotos>,
    cotizador: Cotizador,
}

/// Rutas REST. Van detrás de `sv_plataforma::auth::autenticar`.
pub fn rutas(pool: PgPool, remotos: Arc<Remotos>, cotizador: Cotizador) -> Router {
    let con = |permiso: Permisos, m: MethodRouter<Estado>| {
        m.route_layer(from_fn_with_state(permiso, exigir))
    };
    let idem = from_fn_with_state(pool.clone(), idempotencia);
    let ruta = |r: &str| format!("{PREFIJO}{r}");
    Router::new()
        .route(
            &ruta("/listas"),
            con(EDITAR, post(crear).route_layer(idem.clone())),
        )
        .route(&ruta("/listas/{id}"), con(EDITAR, put(modificar)))
        .route(
            &ruta("/listas/{id}/predeterminar"),
            con(EDITAR, post(predeterminar)),
        )
        .route(&ruta("/listas/{id}/activar"), con(EDITAR, post(activar)))
        .route(
            &ruta("/listas/{id}/desactivar"),
            con(EDITAR, post(desactivar)),
        )
        .route(&ruta("/listas/{id}/items"), con(EDITAR, put(guardar_items)))
        .route(
            &ruta("/listas/{id}/items/{item}"),
            con(EDITAR, delete(quitar_item)),
        )
        .route(&ruta("/listas/{id}/items.csv"), con(LEER, get(exportar)))
        .route(
            &ruta("/promociones"),
            con(EDITAR, post(crear_promocion).route_layer(idem)),
        )
        .route(
            &ruta("/promociones/{id}"),
            con(EDITAR, put(modificar_promocion)),
        )
        .route(&ruta("/promociones/{id}/pausar"), con(EDITAR, post(pausar)))
        .route(
            &ruta("/promociones/{id}/reanudar"),
            con(EDITAR, post(reanudar)),
        )
        .route(
            &ruta("/politica-descuento"),
            con(EDITAR, put(guardar_politica)),
        )
        .route(&ruta("/simular"), con(LEER, post(simular)))
        .route(&ruta("/{*resto}"), any(no_encontrado))
        .method_not_allowed_fallback(metodo_no_admitido)
        .layer(DefaultBodyLimit::max(MAX_CUERPO))
        .with_state(Estado {
            pool,
            remotos,
            cotizador,
        })
}

/// Datos comunes de un comando: quién, dónde y la ruta para los errores.
struct Pedido {
    autor: Autor,
    ruta: String,
}

impl<S: Send + Sync> axum::extract::FromRequestParts<S> for Pedido {
    type Rejection = Response;

    async fn from_request_parts(
        partes: &mut axum::http::request::Parts,
        s: &S,
    ) -> Result<Self, Response> {
        let p = Principal::from_request_parts(partes, s).await?;
        let ruta = partes.uri.path().to_owned();
        let tenant = p.empresa().map_err(|e| Error::from(e).respuesta(&ruta))?;
        Ok(Self {
            autor: Autor { tenant, sub: p.sub },
            ruta,
        })
    }
}

impl Pedido {
    /// Ejecuta con límite de tiempo y traduce el error.
    async fn responder(&self, f: impl Future<Output = Result<Response, Error>>) -> Response {
        match timeout(LIMITE, f).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => e.respuesta(&self.ruta),
            Err(_) => {
                tracing::error!("comando sin terminar a tiempo");
                Problema::nuevo(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "La operación no terminó a tiempo. Vuelva a intentarlo.",
                )
                .en(&self.ruta)
                .into_response()
            }
        }
    }
}

async fn crear(
    State(e): State<Estado>,
    p: Pedido,
    cuerpo: Result<Bytes, BytesRejection>,
) -> Response {
    p.responder(async {
        let l = listas::crear(&e.pool, &p.autor, leer_json(cuerpo)?).await?;
        let lugar = format!("{PREFIJO}/listas/{}", l.id);
        Ok((
            StatusCode::CREATED,
            [(header::LOCATION, lugar)],
            con_etag(l.version, &l),
        )
            .into_response())
    })
    .await
}

async fn modificar(
    State(e): State<Estado>,
    Path(id): Path<String>,
    p: Pedido,
    cabeceras: HeaderMap,
    cuerpo: Result<Bytes, BytesRejection>,
) -> Response {
    p.responder(async {
        let (id, version) = (uuid(&id)?, if_match(&cabeceras)?);
        let d: ListaDatos = leer_json(cuerpo)?;
        let l = listas::modificar(&e.pool, &p.autor, id, version, d).await?;
        Ok(con_etag(l.version, &l).into_response())
    })
    .await
}

async fn predeterminar(State(e): State<Estado>, Path(id): Path<String>, p: Pedido) -> Response {
    p.responder(async {
        listas::predeterminar(&e.pool, &p.autor, uuid(&id)?).await?;
        Ok(StatusCode::NO_CONTENT.into_response())
    })
    .await
}

async fn activar(s: State<Estado>, id: Path<String>, p: Pedido) -> Response {
    cambiar_estado(s, id, p, true).await
}

async fn desactivar(s: State<Estado>, id: Path<String>, p: Pedido) -> Response {
    cambiar_estado(s, id, p, false).await
}

async fn cambiar_estado(
    State(e): State<Estado>,
    Path(id): Path<String>,
    p: Pedido,
    activo: bool,
) -> Response {
    p.responder(async {
        listas::cambiar_estado(&e.pool, &p.autor, uuid(&id)?, activo).await?;
        Ok(StatusCode::NO_CONTENT.into_response())
    })
    .await
}

async fn guardar_items(
    State(e): State<Estado>,
    Path(id): Path<String>,
    p: Pedido,
    cuerpo: Result<Bytes, BytesRejection>,
) -> Response {
    p.responder(async {
        let (id, d) = (uuid(&id)?, leer_json(cuerpo)?);
        let items = listas::guardar_items(&e.pool, &e.remotos, &p.autor, id, d).await?;
        Ok(Json(json!({ "items": items })).into_response())
    })
    .await
}

async fn quitar_item(
    State(e): State<Estado>,
    Path((id, item)): Path<(String, String)>,
    p: Pedido,
) -> Response {
    p.responder(async {
        listas::quitar_item(&e.pool, &p.autor, uuid(&id)?, uuid(&item)?).await?;
        Ok(StatusCode::NO_CONTENT.into_response())
    })
    .await
}

async fn exportar(State(e): State<Estado>, Path(id): Path<String>, p: Pedido) -> Response {
    p.responder(async {
        let id = uuid(&id)?;
        let csv = listas::exportar(&e.pool, p.autor.tenant, id).await?;
        Ok((
            [
                (header::CONTENT_TYPE, "text/csv; charset=utf-8".to_owned()),
                (
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"lista-precios-{id}.csv\""),
                ),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
            ],
            csv,
        )
            .into_response())
    })
    .await
}

async fn crear_promocion(
    State(e): State<Estado>,
    p: Pedido,
    cuerpo: Result<Bytes, BytesRejection>,
) -> Response {
    p.responder(async {
        let d: PromocionDatos = leer_json(cuerpo)?;
        let r = promociones::crear(&e.pool, &e.remotos, &p.autor, d, Reloj::Base).await?;
        let lugar = format!("{PREFIJO}/promociones/{}", r.id);
        Ok((
            StatusCode::CREATED,
            [(header::LOCATION, lugar)],
            con_etag(r.version, &r),
        )
            .into_response())
    })
    .await
}

async fn modificar_promocion(
    State(e): State<Estado>,
    Path(id): Path<String>,
    p: Pedido,
    cabeceras: HeaderMap,
    cuerpo: Result<Bytes, BytesRejection>,
) -> Response {
    p.responder(async {
        let cual = (uuid(&id)?, if_match(&cabeceras)?);
        let d: PromocionDatos = leer_json(cuerpo)?;
        let r = promociones::modificar(&e.pool, &e.remotos, &p.autor, cual, d, Reloj::Base).await?;
        Ok(con_etag(r.version, &r).into_response())
    })
    .await
}

async fn pausar(s: State<Estado>, id: Path<String>, p: Pedido) -> Response {
    cambiar_pausa(s, id, p, true).await
}

async fn reanudar(s: State<Estado>, id: Path<String>, p: Pedido) -> Response {
    cambiar_pausa(s, id, p, false).await
}

async fn cambiar_pausa(
    State(e): State<Estado>,
    Path(id): Path<String>,
    p: Pedido,
    pausada: bool,
) -> Response {
    p.responder(async {
        promociones::pausar(&e.pool, &p.autor, uuid(&id)?, pausada, Reloj::Base).await?;
        Ok(StatusCode::NO_CONTENT.into_response())
    })
    .await
}

async fn guardar_politica(
    State(e): State<Estado>,
    p: Pedido,
    cuerpo: Result<Bytes, BytesRejection>,
) -> Response {
    p.responder(async {
        let r = descuentos::guardar(&e.pool, &p.autor, leer_json(cuerpo)?).await?;
        Ok(Json(r).into_response())
    })
    .await
}

async fn simular(
    State(e): State<Estado>,
    p: Pedido,
    cuerpo: Result<Bytes, BytesRejection>,
) -> Response {
    p.responder(async {
        let r = simulador::simular(&e.cotizador, p.autor.tenant, leer_json(cuerpo)?).await?;
        Ok(Json(r).into_response())
    })
    .await
}

async fn no_encontrado(req: Request) -> Response {
    Error::NoEncontrado.respuesta(req.uri().path())
}

async fn metodo_no_admitido(req: Request) -> Response {
    Problema::nuevo(StatusCode::METHOD_NOT_ALLOWED, "Método no admitido.")
        .en(req.uri().path())
        .into_response()
}

/// Un id que no es UUID no existe (404).
fn uuid(s: &str) -> Result<Uuid, Error> {
    Uuid::parse_str(s).map_err(|_| Error::NoEncontrado)
}

fn con_etag<T: Serialize>(version: i32, v: &T) -> impl IntoResponse + use<T> {
    ([(header::ETAG, format!("\"{version}\""))], cuerpo(v))
}

fn cuerpo(v: &impl Serialize) -> Json<Value> {
    Json(json!(v))
}

/// Versión de `If-Match: "<version>"`.
fn if_match(h: &HeaderMap) -> Result<i32, Error> {
    let v = h.get(header::IF_MATCH).ok_or(Error::Peticion(
        "Falta la cabecera If-Match con la versión del recurso (p. ej. \"3\").",
    ))?;
    v.to_str()
        .ok()
        .and_then(|v| v.strip_prefix('"')?.strip_suffix('"'))
        .filter(|v| v.starts_with(|c: char| ('1'..='9').contains(&c)))
        .and_then(|v| v.parse().ok())
        .ok_or(Error::Peticion(
            "If-Match debe ser la versión entre comillas (p. ej. \"3\").",
        ))
}

/// Lee el cuerpo sin admitir campos desconocidos: 400 si no es un objeto JSON y
/// 422 con el campo si un dato falta, sobra o no tiene la forma del contrato.
fn leer_json<T: DeserializeOwned>(cuerpo: Result<Bytes, BytesRejection>) -> Result<T, Error> {
    let cuerpo = cuerpo.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => Error::Grande,
        _ => Error::Peticion("No se pudo leer el cuerpo de la petición."),
    })?;
    let v: Value = serde_json::from_slice(&cuerpo)
        .ok()
        .filter(Value::is_object)
        .ok_or(Error::Peticion("El cuerpo debe ser un objeto JSON."))?;
    serde_path_to_error::deserialize(v).map_err(|e| {
        let ruta = e.path().to_string();
        let m = e.inner().to_string();
        let nombrado = |prefijo: &str| {
            let campo = m.strip_prefix(prefijo)?.split('`').next()?;
            // La ruta es la del objeto o ya termina en el campo.
            Some(if ruta == "." {
                campo.to_owned()
            } else if ruta == campo || ruta.ends_with(&format!(".{campo}")) {
                ruta.clone()
            } else {
                format!("{ruta}.{campo}")
            })
        };
        if let Some(c) = nombrado("missing field `") {
            Error::campo(&c, "Es obligatorio.")
        } else if let Some(c) = nombrado("unknown field `") {
            Error::campo(&c, "Campo no permitido.")
        } else {
            Error::campo(&ruta, "Valor inválido.")
        }
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;
    use crate::listas::ItemsDatos;

    fn campo<T: DeserializeOwned>(v: &str) -> String {
        match leer_json::<T>(Ok(Bytes::copy_from_slice(v.as_bytes()))) {
            Err(Error::Validacion(c)) => format!("{c:?}"),
            Err(e) => e.to_string(),
            Ok(_) => "ok".into(),
        }
    }

    #[test]
    fn el_error_nombra_el_campo() {
        for (v, espera) in [
            (r#"{"nombre":"a","vigenteDesde":"2026-01-01"}"#, "ok"),
            (
                r#"{"vigenteDesde":"2026-01-01"}"#,
                r#"{"nombre": ["Es obligatorio."]}"#,
            ),
            (
                r#"{"nombre":"a","vigenteDesde":"2026-02-30"}"#,
                r#"{"vigenteDesde": ["Valor inválido."]}"#,
            ),
            (
                r#"{"nombre":"a","vigenteDesde":"2026-01-01","tenantId":"x"}"#,
                r#"{"tenantId": ["Campo no permitido."]}"#,
            ),
            (
                r#"{"nombre":"a","vigenteDesde":"2026-01-01","establecimientoIds":["x"]}"#,
                r#"{"establecimientoIds[0]": ["Valor inválido."]}"#,
            ),
            ("[]", "El cuerpo debe ser un objeto JSON."),
            ("{", "El cuerpo debe ser un objeto JSON."),
        ] {
            assert!(
                campo::<ListaDatos>(v).contains(espera),
                "{v}: {}",
                campo::<ListaDatos>(v)
            );
        }
        let id = Uuid::nil();
        for (item, espera) in [
            (
                format!(r#"{{"productoId":"{id}","productoUnidadId":"{id}"}}"#),
                r#""items[0].valor": ["Es obl"#,
            ),
            (
                format!(r#"{{"productoId":"{id}","productoUnidadId":"{id}","valor":1.5}}"#),
                r#""items[0].valor": ["Valor inv"#,
            ),
            (
                format!(r#"{{"productoId":"{id}","productoUnidadId":"{id}","valor":"1","x":1}}"#),
                r#""items[0].x": ["Campo no"#,
            ),
        ] {
            let v = format!(r#"{{"items":[{item}]}}"#);
            assert!(
                campo::<ItemsDatos>(&v).contains(espera),
                "{}",
                campo::<ItemsDatos>(&v)
            );
        }
    }

    #[test]
    fn versiones() {
        let leer = |v: &str| {
            let mut h = HeaderMap::new();
            h.insert(header::IF_MATCH, v.parse().unwrap());
            if_match(&h).ok()
        };
        assert_eq!(leer("\"3\""), Some(3));
        for mal in [
            "3",
            "\"0\"",
            "\"+3\"",
            "\"x\"",
            "*",
            "\"99999999999\"",
            "W/\"3\"",
        ] {
            assert_eq!(leer(mal), None, "{mal}");
        }
        assert!(if_match(&HeaderMap::new()).is_err());
    }
}
