use std::{future::Future, time::Duration};

use axum::{Router, body::Body};
use http::{Method, Request, StatusCode, header};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::{Uuid, uuid};

use super::{Alg, Claims, IdpFalso, TENANT_A, TENANT_B, alterar, claim_tenant, sin_firma};

/// Resultado de una llamada desde el punto de vista de la seguridad.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resultado {
    /// Pasó la autenticación y la autorización.
    Aceptado,
    /// 401 / `Unauthenticated`.
    NoAutenticado,
    /// 403 / `PermissionDenied`.
    Prohibido,
    /// 5xx o equivalente.
    ErrorServidor,
}

/// Llama a `ruta` con el token (vacío = sin cabecera) y un cuerpo JSON opcional.
/// Comprueba que un 401 lleve `WWW-Authenticate`.
pub async fn llamada_http(
    app: &Router,
    metodo: Method,
    ruta: &str,
    token: &str,
    cuerpo: Option<Value>,
) -> Resultado {
    let mut r = Request::builder().method(metodo).uri(ruta);
    if !token.is_empty() {
        r = r.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let cuerpo = cuerpo.map_or_else(Body::empty, |v| Body::from(v.to_string()));
    let r = r
        .header(header::CONTENT_TYPE, "application/json")
        .body(cuerpo)
        .unwrap();
    let respuesta = app.clone().oneshot(r).await.unwrap();
    match respuesta.status() {
        StatusCode::UNAUTHORIZED => {
            let desafio = respuesta.headers().get(header::WWW_AUTHENTICATE);
            assert!(
                desafio.is_some_and(|d| d.as_bytes().starts_with(b"Bearer")),
                "401 sin WWW-Authenticate: Bearer"
            );
            Resultado::NoAutenticado
        }
        StatusCode::FORBIDDEN => Resultado::Prohibido,
        s if s.is_server_error() => Resultado::ErrorServidor,
        _ => Resultado::Aceptado,
    }
}

/// Batería de seguridad de un endpoint protegido (`02-identidad` design §8,
/// ADR-019). El verificador del servicio debe usar [`IdpFalso::config`].
///
/// El acceso cruzado entre empresas (IDOR) y el tenant en el cuerpo dependen de
/// los datos del servicio: se prueban aparte con [`Self::token_de_otra_empresa`].
pub struct Bateria<'a> {
    /// IdP que firma los tokens.
    pub idp: &'a IdpFalso,
    /// *Claims* de un token que debe pasar.
    pub valido: Claims,
    /// Token válido sin el permiso del endpoint.
    pub sin_permiso: Option<Claims>,
}

impl Bateria<'_> {
    /// Token válido de la otra empresa sintética, con los mismos roles.
    #[must_use]
    pub fn token_de_otra_empresa(&self) -> String {
        let (tenant, roles) = self.valido.empresa().expect("valido es de un usuario");
        let ajeno = if tenant == TENANT_B {
            TENANT_A
        } else {
            TENANT_B
        };
        let roles: Vec<&str> = roles.iter().map(String::as_str).collect();
        let claims = self.valido.con("tenant", claim_tenant(&[(ajeno, &roles)]));
        self.idp.firmar(&claims)
    }

    /// Corre todos los casos contra `llamar` (recibe el token, vacío = sin
    /// token). Falla con la lista completa de diferencias.
    pub async fn ejecutar<F, Fut>(&self, llamar: F)
    where
        F: Fn(String) -> Fut,
        Fut: Future<Output = Resultado>,
    {
        use Resultado::{Aceptado, NoAutenticado, Prohibido};
        const OTRA: Uuid = uuid!("0193a1c0-0000-7000-8000-0000000000ff");
        let (i, v) = (self.idp, &self.valido);
        let servicio = i.servicio("svc-prueba");
        let mut casos: Vec<(&str, String, Resultado)> = vec![
            ("valido", i.firmar(v), Aceptado),
            ("sin_token", String::new(), NoAutenticado),
            ("token_basura", "no-es-un-jwt".into(), NoAutenticado),
            (
                "vencido",
                i.firmar(&v.con_fecha("exp", -120)),
                NoAutenticado,
            ),
            (
                "vencido_dentro_de_tolerancia",
                i.firmar(&v.con_fecha("exp", -10)),
                Aceptado,
            ),
            (
                "aun_no_vigente",
                i.firmar(&v.con_fecha("nbf", 300)),
                NoAutenticado,
            ),
            (
                "iss_incorrecto",
                i.firmar(&v.con("iss", "https://otro.test/realms/sisventas")),
                NoAutenticado,
            ),
            (
                "aud_incorrecto",
                i.firmar(&v.con("aud", json!(["otra-api", "account"]))),
                NoAutenticado,
            ),
            ("sin_exp", i.firmar(&v.sin("exp")), NoAutenticado),
            ("alg_none", sin_firma(v), NoAutenticado),
            (
                "hs256_con_clave_publica",
                i.confusion_de_clave(v),
                NoAutenticado,
            ),
            (
                "firma_alterada",
                alterar(&i.firmar(v), &v.con("sub", "otro")),
                NoAutenticado,
            ),
            ("kid_desconocido", i.firmar_no_publicada(v), NoAutenticado),
            (
                "servicio_con_tenant",
                i.firmar(&servicio.con("tenant", claim_tenant(&[(TENANT_A, &[])]))),
                NoAutenticado,
            ),
            (
                "servicio_sin_client_id",
                i.firmar(&servicio.sin("client_id")),
                NoAutenticado,
            ),
            (
                "usuario_de_cliente_svc",
                i.firmar(
                    &i.plataforma()
                        .con("roles", json!([]))
                        .con("azp", "svc-prueba"),
                ),
                NoAutenticado,
            ),
            ("platform_admin", i.firmar(&i.plataforma()), Prohibido),
            (
                "platform_admin_con_empresa",
                i.firmar(
                    &i.plataforma()
                        .con("tenant", claim_tenant(&[(TENANT_A, &["empresa-owner"])])),
                ),
                NoAutenticado,
            ),
        ];
        if let Some((tenant, roles)) = v.empresa() {
            let r: Vec<&str> = roles.iter().map(String::as_str).collect();
            casos.extend([
                (
                    "tenant_sin_empresa",
                    i.firmar(&v.sin("tenant")),
                    NoAutenticado,
                ),
                (
                    "tenant_vacio",
                    i.firmar(&v.con("tenant", json!({}))),
                    NoAutenticado,
                ),
                (
                    "tenant_dos_empresas",
                    i.firmar(&v.con("tenant", claim_tenant(&[(tenant, &r), (OTRA, &r)]))),
                    NoAutenticado,
                ),
                (
                    "tenant_no_uuid",
                    i.firmar(&v.con("tenant", json!({"empresa-1": {}}))),
                    NoAutenticado,
                ),
                (
                    "tenant_no_objeto",
                    i.firmar(&v.con("tenant", tenant.to_string())),
                    NoAutenticado,
                ),
            ]);
            if let Some(s) = &self.sin_permiso {
                // R54: los roles fuera de `tenant` no conceden nada.
                let fuera = s.con(
                    "resource_access",
                    json!({"sisventas-api": {"roles": roles}}),
                );
                casos.push(("roles_fuera_de_tenant", i.firmar(&fuera), Prohibido));
            }
        }
        if let Some(s) = &self.sin_permiso {
            casos.push(("sin_permiso", i.firmar(s), Prohibido));
        }

        let mut fallos = Vec::new();
        for (nombre, token, espera) in casos {
            let r = llamar(token).await;
            if r != espera {
                fallos.push(format!("{nombre}: {r:?}, se esperaba {espera:?}"));
            }
        }
        // Al final: la rotación cambia la clave activa.
        tokio::time::sleep(Duration::from_millis(5)).await;
        i.rotar(Alg::Es256);
        let r = llamar(i.firmar(v)).await;
        if r != Aceptado {
            fallos.push(format!("kid_rotado: {r:?}, se esperaba Aceptado"));
        }
        assert!(
            fallos.is_empty(),
            "batería de seguridad:\n{}",
            fallos.join("\n")
        );
    }
}
