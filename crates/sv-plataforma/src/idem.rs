//! `Idempotency-Key` en los comandos REST (R83), igual que `libs-go/idem`: un
//! reintento con la misma clave recibe la respuesta guardada sin volver a
//! ejecutar el comando.
//!
//! La clave se guarda por empresa en la tabla `idempotencia` (RLS):
//!
//! - falta la cabecera → 400;
//! - la clave ya se usó con otra petición (método, ruta con query o cuerpo) → 422;
//! - la petición original sigue en curso → 409;
//! - respuesta < 500 → se guarda y se repite con `Idempotent-Replayed: true`; si
//!   el cuerpo pasa de 1 MiB, se guarda sin él (R88);
//! - 5xx o pánico → se borra la reserva y un reintento vuelve a ejecutar.
//!
//! El comando corre en su propia tarea: si el cliente se desconecta, termina
//! igual y su respuesta queda guardada.
//!
//! La reserva y la respuesta van en transacciones aparte del efecto: si el
//! proceso cae entre las dos, la clave queda en curso (409) hasta vencer (24 h;
//! la borra el relay, R84).

use axum::{
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use sqlx::{PgPool, types::Json};
use tracing::Instrument as _;

use crate::{auth::Principal, datos::TxTenant, problema::Problema, tenant::TenantId};

/// Cabecera de la petición.
pub const CABECERA: &str = "idempotency-key";
/// Marca una respuesta repetida desde lo guardado.
pub const CABECERA_REPETIDA: &str = "idempotent-replayed";

/// Cuerpo máximo de la petición (413) y de la respuesta que se guarda.
const MAX_CUERPO: usize = 1 << 20;
const MAX_LARGO_CLAVE: usize = 255;
/// `estado` de una petición sin terminar.
const EN_CURSO: i16 = 0;

/// Cabeceras de la respuesta que se guardan y se repiten.
const GUARDADAS: [HeaderName; 5] = [
    header::CONTENT_TYPE,
    header::CONTENT_LOCATION,
    header::LOCATION,
    header::ETAG,
    header::LAST_MODIFIED,
];

/// Respuesta repetible (columna `respuesta`).
#[derive(Default, Deserialize, Serialize)]
struct Guardada {
    #[serde(default)]
    cabeceras: Vec<(String, String)>,
    /// Base64: se repite byte a byte.
    cuerpo: String,
}

struct Reserva {
    pool: PgPool,
    tenant: TenantId,
    clave: String,
}

enum Previa {
    Nueva,
    Repetir(StatusCode, Guardada),
    OtraPeticion,
    EnCurso,
}

/// *Middleware* que exige `Idempotency-Key`. El pool es el del rol `<svc>_app`.
/// Va después de [`crate::auth::autenticar`] y de los permisos.
pub async fn idempotencia(State(pool): State<PgPool>, req: Request, next: Next) -> Response {
    let ruta = req.uri().path().to_owned();
    let problema = |estado, detalle| Problema::nuevo(estado, detalle).en(&ruta).into_response();
    let Some(clave) = leer_clave(req.headers()) else {
        return problema(
            StatusCode::BAD_REQUEST,
            "Falta la cabecera Idempotency-Key o no es válida.",
        );
    };
    let Some(tenant) = req.extensions().get::<Principal>().and_then(|p| p.tenant) else {
        tracing::error!("idempotencia sin empresa: va después de la autenticación");
        return interno(&ruta);
    };
    let (partes, cuerpo) = req.into_parts();
    let Ok(cuerpo) = to_bytes(cuerpo, MAX_CUERPO).await else {
        return problema(
            StatusCode::PAYLOAD_TOO_LARGE,
            "El cuerpo de la petición es demasiado grande.",
        );
    };
    let mut huella = Sha256::new();
    huella.update(format!("{}\n{}\n", partes.method, partes.uri));
    huella.update(&cuerpo);
    let huella = huella.finalize().to_vec();

    let r = Reserva {
        pool,
        tenant,
        clave,
    };
    match r.reservar(&huella).await {
        Ok(Previa::Nueva) => {}
        Ok(Previa::Repetir(estado, g)) => {
            return repetir(estado, g).unwrap_or_else(|| interno(&ruta));
        }
        Ok(Previa::OtraPeticion) => {
            return problema(
                StatusCode::UNPROCESSABLE_ENTITY,
                "La Idempotency-Key ya se usó con otra petición.",
            );
        }
        Ok(Previa::EnCurso) => {
            return problema(
                StatusCode::CONFLICT,
                "Hay una petición en curso con la misma Idempotency-Key.",
            );
        }
        Err(error) => {
            tracing::error!(%error, "no se pudo reservar la Idempotency-Key");
            return interno(&ruta);
        }
    }
    let req = Request::from_parts(partes, Body::from(cuerpo));
    let tarea = tokio::spawn(r.ejecutar(req, next, ruta.clone()).in_current_span());
    tarea.await.unwrap_or_else(|_| interno(&ruta))
}

/// Acepta el valor tal cual o entre comillas (*sf-string* del borrador IETF).
fn leer_clave(h: &HeaderMap) -> Option<String> {
    let v = h.get(CABECERA)?.to_str().ok()?.trim();
    let v = v
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .unwrap_or(v);
    let valida = !v.is_empty()
        && v.len() <= MAX_LARGO_CLAVE
        && v.bytes().all(|b| (0x20..=0x7e).contains(&b));
    valida.then(|| v.to_owned())
}

fn interno(ruta: &str) -> Response {
    Problema::nuevo(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Error interno del servidor.",
    )
    .en(ruta)
    .into_response()
}

fn repetir(estado: StatusCode, g: Guardada) -> Option<Response> {
    let mut r = (estado, STANDARD.decode(g.cuerpo).ok()?).into_response();
    let h = r.headers_mut();
    h.remove(header::CONTENT_TYPE);
    for (k, v) in g.cabeceras {
        h.append(
            HeaderName::try_from(k).ok()?,
            HeaderValue::try_from(v).ok()?,
        );
    }
    h.insert(CABECERA_REPETIDA, HeaderValue::from_static("true"));
    Some(r)
}

impl Reserva {
    async fn reservar(&self, huella: &[u8]) -> Result<Previa, sqlx::Error> {
        let mut tx = TxTenant::iniciar(&self.pool, self.tenant).await?;
        let nueva = sqlx::query(
            "INSERT INTO idempotencia AS i (tenant_id, clave, hash_req, respuesta, estado)
             VALUES ($1, $2, $3, '{}', 0)
             ON CONFLICT (tenant_id, clave) DO UPDATE
                SET hash_req = EXCLUDED.hash_req, respuesta = '{}', estado = 0, creado_en = now()
              WHERE i.creado_en < now() - interval '24 hours'",
        )
        .bind(self.tenant.uuid())
        .bind(&self.clave)
        .bind(huella)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        if nueva {
            tx.confirmar().await?;
            return Ok(Previa::Nueva);
        }
        let (previo, estado, respuesta): (Vec<u8>, i16, Json<serde_json::Value>) = sqlx::query_as(
            "SELECT hash_req, estado, respuesta FROM idempotencia WHERE tenant_id = $1 AND clave = $2",
        )
        .bind(self.tenant.uuid())
        .bind(&self.clave)
        .fetch_one(&mut *tx)
        .await?;
        if previo != huella {
            return Ok(Previa::OtraPeticion);
        }
        if estado == EN_CURSO {
            return Ok(Previa::EnCurso);
        }
        let estado = u16::try_from(estado)
            .ok()
            .and_then(|e| StatusCode::from_u16(e).ok())
            .ok_or_else(|| sqlx::Error::Decode("idempotencia.estado inválido".into()))?;
        let guardada =
            serde_json::from_value(respuesta.0).map_err(|e| sqlx::Error::Decode(e.into()))?;
        Ok(Previa::Repetir(estado, guardada))
    }

    /// Ejecuta el comando y guarda su respuesta, o libera la clave.
    async fn ejecutar(self, req: Request, next: Next, ruta: String) -> Response {
        // Otra tarea: un pánico llega aquí como error y la clave se libera.
        let r = tokio::spawn(next.run(req).in_current_span()).await;
        let r = match r {
            Ok(r) if !r.status().is_server_error() => r,
            otro => {
                self.liberar().await;
                return otro.unwrap_or_else(|_| {
                    tracing::error!("pánico en un comando");
                    interno(&ruta)
                });
            }
        };
        let (mut partes, cuerpo) = r.into_parts();
        // Las respuestas de los comandos son pequeñas y ya están en memoria.
        let cuerpo = match to_bytes(cuerpo, usize::MAX).await {
            Ok(c) => c,
            Err(error) => {
                tracing::error!(%error, "no se pudo leer la respuesta del comando");
                partes.headers.remove(header::CONTENT_TYPE);
                Bytes::new()
            }
        };
        self.guardar(partes.status, &partes.headers, &cuerpo).await;
        Response::from_parts(partes, Body::from(cuerpo))
    }

    async fn guardar(&self, estado: StatusCode, cabeceras: &HeaderMap, cuerpo: &Bytes) {
        // El comando ya se ejecutó: liberar la clave permitiría repetirlo. Una
        // respuesta demasiado grande se guarda sin cuerpo (R88).
        let excede = cuerpo.len() > MAX_CUERPO;
        if excede {
            tracing::warn!(
                max = MAX_CUERPO,
                "respuesta demasiado grande para Idempotency-Key; se guarda sin cuerpo"
            );
        }
        let g = Guardada {
            cabeceras: GUARDADAS
                .iter()
                .filter(|k| !excede || *k != header::CONTENT_TYPE)
                .flat_map(|k| {
                    cabeceras
                        .get_all(k)
                        .iter()
                        .filter_map(|v| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
                })
                .collect(),
            cuerpo: if excede {
                String::new()
            } else {
                STANDARD.encode(cuerpo)
            },
        };
        let r = async {
            let mut tx = TxTenant::iniciar(&self.pool, self.tenant).await?;
            sqlx::query(
                "UPDATE idempotencia SET estado = $3, respuesta = $4 WHERE tenant_id = $1 AND clave = $2",
            )
            .bind(self.tenant.uuid())
            .bind(&self.clave)
            .bind(i32::from(estado.as_u16()))
            .bind(Json(g))
            .execute(&mut *tx)
            .await?;
            tx.confirmar().await
        };
        if let Err(error) = r.await {
            tracing::error!(%error, "no se pudo guardar la respuesta de Idempotency-Key; la clave queda en curso hasta vencer");
        }
    }

    async fn liberar(&self) {
        let r = async {
            let mut tx = TxTenant::iniciar(&self.pool, self.tenant).await?;
            sqlx::query(
                "DELETE FROM idempotencia WHERE tenant_id = $1 AND clave = $2 AND estado = 0",
            )
            .bind(self.tenant.uuid())
            .bind(&self.clave)
            .execute(&mut *tx)
            .await?;
            tx.confirmar().await
        };
        if let Err(error) = r.await {
            tracing::error!(%error, "no se pudo liberar la Idempotency-Key; queda en curso hasta vencer");
        }
    }
}
