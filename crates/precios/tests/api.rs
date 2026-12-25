//! Servicio completo (HTTP, gRPC, relay y consumidores), seguridad y subgrafo.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

mod comun;

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_graphql::{
    Positioned, SDLExportOptions,
    parser::{
        parse_schema,
        types::{InputValueDefinition, TypeKind, TypeSystemDefinition},
    },
};
use axum::{
    Router,
    body::{Body, to_bytes},
};
use comun::{
    app::{CAJA, PAPEL},
    bd, evento, filas,
    grpc::{Cliente, linea, porcentaje, rechazo, venta},
    hasta,
};
use http::{Request, StatusCode, header};
use precios::{
    condiciones::CacheCondiciones,
    config::Config,
    descuentos, graphql,
    listas::{self, Autor},
    promociones,
    proto::{
        catalogo::{
            self,
            catalogo_service_server::{CatalogoService, CatalogoServiceServer},
        },
        organizacion::{
            self,
            organizacion_service_server::{OrganizacionService, OrganizacionServiceServer},
        },
        precios::{
            CalcularImpuestosRequest, CotizarRequest, SolicitarSnapshotsRequest,
            motor_precios_service_client::MotorPreciosServiceClient,
        },
    },
    remotos::Encolados,
    replicas::Catalogo,
    servicio::{Servicio, rutas},
};
use serde_json::{Value, json};
use sv_plataforma::{
    auth::Verificador,
    datos::TxTenant,
    eventos::subject_nats,
    tenant::TenantId,
    testkit::{Bateria, Bd, IdpFalso, Nats, Resultado, TENANT_A, TENANT_B, llamada_http},
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::{
    Code, Request as Peticion, Response, Status,
    transport::{Channel, Server, server::TcpIncoming},
};
use tower::ServiceExt as _;
use uuid::Uuid;

const CONSULTA: &str = "{ politicaDescuento { rol topePorcentaje } }";

async fn graphql(app: &Router, token: &str, consulta: &str) -> (StatusCode, Value) {
    let r = Request::post("/graphql")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"query": consulta}).to_string()))
        .unwrap();
    let r = app.clone().oneshot(r).await.unwrap();
    let estado = r.status();
    let cuerpo = to_bytes(r.into_body(), 1 << 20).await.unwrap();
    (estado, serde_json::from_slice(&cuerpo).unwrap_or_default())
}

async fn app(bd: &Bd, idp: &IdpFalso) -> Router {
    let v = Verificador::nuevo(idp.config(precios::politica().unwrap()))
        .await
        .unwrap();
    let remotos = Arc::new(comun::catalogo::remotos("http://127.0.0.1:1").await);
    let pool = bd.pool_app().await;
    let condiciones = CacheCondiciones::nueva(pool.clone());
    rutas(&pool, v, remotos, condiciones, Vec::new())
}

#[tokio::test]
async fn seguridad_del_subgrafo() {
    let (bd, idp) = (bd().await, IdpFalso::iniciar().await);
    let app = app(&bd, &idp).await;
    Bateria {
        idp: &idp,
        valido: idp.usuario(TENANT_A, &["vendedor"]),
        sin_permiso: Some(idp.usuario(TENANT_A, &["otro-rol"])),
    }
    .ejecutar(|t| {
        let app = app.clone();
        async move {
            let cuerpo = json!({"query": CONSULTA});
            let r = llamada_http(&app, http::Method::POST, "/graphql", &t, Some(cuerpo)).await;
            if r != Resultado::Aceptado {
                return r;
            }
            // El permiso se decide en cada consulta: 200 con el código en errors.
            let (_, v) = graphql(&app, &t, CONSULTA).await;
            match v["errors"][0]["extensions"]["code"].as_str() {
                None => Resultado::Aceptado,
                Some("FORBIDDEN") => Resultado::Prohibido,
                Some(_) => Resultado::ErrorServidor,
            }
        }
    })
    .await;
}

#[tokio::test]
async fn politica_de_descuento_por_empresa() {
    let (bd, idp) = (bd().await, IdpFalso::iniciar().await);
    let pool = bd.pool_app().await;
    let app = app(&bd, &idp).await;
    let token = idp.firmar(&idp.usuario(TENANT_A, &["cajero"]));
    let politica = |vendedor: &str, cajero: Value| {
        let t = |rol: &str, v: Value| json!({"rol": rol, "topePorcentaje": v});
        json!({"data": {"politicaDescuento": [
            t("empresa-owner", Value::Null), t("empresa-admin", Value::Null), t("vendedor", vendedor.into()),
            t("cajero", cajero), t("almacenero", Value::Null), t("reportes-lectura", Value::Null),
        ]}})
    };
    // Sin política guardada, la inicial.
    let (estado, v) = graphql(&app, &token, CONSULTA).await;
    assert_eq!(estado, StatusCode::OK);
    assert_eq!(v, politica("10", "10".into()));
    for (t, tope) in [(TENANT_A, "10.50"), (TENANT_B, "99")] {
        let mut tx = TxTenant::iniciar(&pool, TenantId::try_from(t).unwrap())
            .await
            .unwrap();
        sqlx::query("INSERT INTO politica_descuento VALUES ($1, 'vendedor', $2::numeric), ($1, 'cajero', NULL)")
            .bind(t)
            .bind(tope)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.confirmar().await.unwrap();
    }
    let (_, v) = graphql(&app, &token, CONSULTA).await;
    assert_eq!(v, politica("10.5", Value::Null));
    // El detalle de un fallo interno no sale.
    pool.close().await;
    let owner = sv_plataforma::datos::abrir(&bd.owner, 1).await.unwrap();
    sqlx::query("DROP TABLE politica_descuento")
        .execute(&owner)
        .await
        .unwrap();
    let (_, v) = graphql(&app, &token, CONSULTA).await;
    assert_eq!(v["errors"][0]["message"], "Error interno.");
    assert_eq!(v["errors"][0]["extensions"]["code"], "INTERNAL");
}

/// Tipos, campos con sus argumentos y valores del SDL, sin los de federación ni
/// las descripciones.
fn definiciones(sdl: &str) -> BTreeMap<String, Vec<String>> {
    let doc = parse_schema(sdl).unwrap();
    let entradas = |v: &[Positioned<InputValueDefinition>]| {
        let mut r: Vec<String> = v
            .iter()
            .map(|a| {
                let defecto = a.node.default_value.as_ref();
                let defecto = defecto
                    .map(|d| format!(" = {}", d.node))
                    .unwrap_or_default();
                format!("{}: {}{defecto}", a.node.name.node, a.node.ty.node)
            })
            .collect();
        r.sort();
        r
    };
    let mut tipos = BTreeMap::new();
    for d in doc.definitions {
        let TypeSystemDefinition::Type(t) = d else {
            continue;
        };
        let mut campos = match &t.node.kind {
            TypeKind::Object(o) => o
                .fields
                .iter()
                .map(|f| {
                    let args = entradas(&f.node.arguments).join(", ");
                    format!("{}({args}): {}", f.node.name.node, f.node.ty.node)
                })
                .collect(),
            TypeKind::Enum(e) => e
                .values
                .iter()
                .map(|v| v.node.value.node.to_string())
                .collect(),
            TypeKind::InputObject(o) => entradas(&o.fields),
            _ => vec![],
        };
        campos.retain(|c| !c.starts_with('_'));
        campos.sort();
        for k in &t.node.directives {
            if k.node.name.node == "key" {
                campos.push("@key".into());
            }
        }
        tipos.insert(t.node.name.node.to_string(), campos);
    }
    tipos.retain(|t, _| !t.starts_with('_'));
    tipos
}

/// Lo que sirve el subgrafo es el contrato, ni más ni menos.
#[test]
fn subgrafo_igual_al_contrato() {
    let opciones = SDLExportOptions::new().federation();
    let servido = definiciones(&graphql::esquema().sdl_with_options(opciones));
    let contrato = definiciones(
        &std::fs::read_to_string(comun::contratos().join("graphql/precios.graphql")).unwrap(),
    );
    assert!(contrato.len() >= 20, "{contrato:?}");
    assert_eq!(servido, contrato);
}

fn entorno(bd: &Bd, idp: &IdpFalso, nats: &Nats) -> Config {
    Config::con_busqueda(|v| {
        Some(match v {
            "SV_HTTP_ADDR" | "SV_GRPC_ADDR" => "127.0.0.1:0".to_owned(),
            "SV_PG_DSN_APP" => bd.app.clone(),
            "SV_PG_DSN_OWNER" => bd.owner.clone(),
            "SV_PG_DSN_RELAY" => bd.relay.clone(),
            "SV_NATS_URL" => nats.url().to_owned(),
            "SV_IDP_ISSUER" => idp.issuer().to_owned(),
            "SV_IDP_JWKS_URL" => idp.jwks_url(),
            "SV_IDP_JWKS_REFRESCO_MIN" => "1ms".to_owned(),
            // Sin uso en esta prueba: conectan en la primera llamada.
            "SV_CATALOGO_URL" | "SV_ORGANIZACION_URL" | "SV_IDP_TOKEN_URL" => {
                "http://127.0.0.1:1".to_owned()
            }
            "SV_IDP_CLIENT_ID" | "SV_IDP_CLIENT_SECRET" => "svc-precios".to_owned(),
            _ => return None,
        })
    })
    .unwrap()
}

/// Migra una base vacía, sirve, llena las réplicas por eventos y se apaga.
#[tokio::test]
async fn servicio_completo() {
    let bd = sv_plataforma::testkit::postgres().await.bd().await;
    let (idp, servidor) = (IdpFalso::iniciar().await, Nats::iniciar().await);
    let c = servidor.conectar().await;
    servidor
        .crear_streams(&c, &["catalogo", "organizacion", "precios"])
        .await;
    let s = Servicio::preparar(entorno(&bd, &idp, &servidor))
        .await
        .unwrap();
    let (http, grpc) = s.direcciones().unwrap();
    let parar = CancellationToken::new();
    let tarea = tokio::spawn(s.servir(parar.clone()));

    let salud = format!("http://{http}/health/ready");
    hasta("servicio listo", || async {
        reqwest::get(&salud)
            .await
            .is_ok_and(|r| r.status().is_success())
    })
    .await;
    let e = evento(
        "organizacion/ejemplos/OrganizacionSnapshot",
        TENANT_A,
        |_| {},
    );
    c.js.publish(subject_nats(&e.tipo).unwrap(), e.a_json().unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let pool = bd.pool_app().await;
    hasta("réplica desde el snapshot", || async {
        filas(&pool, TENANT_A, "r_tasas", "id").await.len() == 2
    })
    .await;

    let grpc = format!("http://{grpc}");
    seguridad_grpc(&idp, &grpc).await;
    cambios_en_la_cache(&pool, &idp, &grpc).await;
    promocion_nueva_en_el_subgrafo(&pool, &idp, &format!("http://{http}/graphql")).await;

    parar.cancel();
    let r = tokio::time::timeout(Duration::from_secs(15), tarea)
        .await
        .unwrap()
        .unwrap();
    assert!(r.is_ok(), "{r:?}");
}

/// `Cotizar` usa la caché que escucha los avisos: un tope nuevo se ve sin
/// esperar a que venza (60 s).
async fn cambios_en_la_cache(pool: &sqlx::PgPool, idp: &IdpFalso, url: &str) {
    let e = evento("catalogo/ejemplos/CatalogoSnapshot", TENANT_A, |_| {});
    comun::aplicar(pool, &Catalogo, &e).await;
    let c = Cliente::nuevo(url, idp).await;
    let mut l = linea("1", PAPEL, CAJA, "1");
    l.descuento = porcentaje("15");
    l.precio_manual = "100".into();
    let general = json!({"nombre": "General", "vigenteDesde": "2026-01-01"});
    let autor = Autor {
        tenant: TenantId::try_from(TENANT_A).unwrap(),
        sub: "ana".into(),
    };
    listas::crear(pool, &autor, serde_json::from_value(general).unwrap())
        .await
        .unwrap();
    let v = venta(TENANT_A, vec![l]);
    let e = c.cotizar(v.clone()).await.unwrap_err();
    assert_eq!(rechazo(&e), [("1".into(), "DESCUENTO_SUPERA_TOPE".into())]);
    let politica = json!({"topes": [{"rol": "vendedor", "topePorcentaje": "20"}]});
    descuentos::guardar(pool, &autor, serde_json::from_value(politica).unwrap())
        .await
        .unwrap();
    hasta("tope nuevo en la caché", || async {
        c.cotizar(v.clone()).await.is_ok()
    })
    .await;
}

/// El subgrafo comparte esa caché: una promoción nueva se ve sin esperar.
async fn promocion_nueva_en_el_subgrafo(pool: &sqlx::PgPool, idp: &IdpFalso, url: &str) {
    let consulta = json!({
        "query": "query($r: [_Any!]!) { _entities(representations: $r) { ... on Producto { promocionVigente { nombre } } } }",
        "variables": {"r": [{"__typename": "Producto", "id": PAPEL}]},
    });
    let token = idp.firmar(&idp.usuario(TENANT_A, &["vendedor"]));
    let http = reqwest::Client::new();
    let vigente = || async {
        let r = http.post(url).bearer_auth(&token).json(&consulta).send();
        let v: Value = r.await.unwrap().json().await.unwrap();
        assert_eq!(v.get("errors"), None, "{v}");
        v["data"]["_entities"][0]["promocionVigente"]["nombre"].clone()
    };
    assert_eq!(vigente().await, Value::Null);
    let p = json!({
        "nombre": "Nueva", "tipo": "PRODUCTO", "regla": {"productoIds": [PAPEL]},
        "beneficio": {"tipo": "PORCENTAJE", "valor": "5"},
        "vigenteDesde": "2026-01-01T00:00:00Z", "vigenteHasta": "2090-01-01T00:00:00Z",
    });
    let autor = Autor {
        tenant: TenantId::try_from(TENANT_A).unwrap(),
        sub: "ana".into(),
    };
    let r = comun::catalogo::remotos("http://127.0.0.1:1").await;
    let p = serde_json::from_value(p).unwrap();
    promociones::crear(pool, &r, &autor, p, promociones::Reloj::Base)
        .await
        .unwrap();
    hasta("promoción nueva en el subgrafo", || async {
        vigente().await == "Nueva"
    })
    .await;
}

async fn seguridad_grpc(idp: &IdpFalso, url: &str) {
    let canal = Channel::from_shared(url.to_owned())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let pedir = |token: String, tenant: String| {
        let mut c = MotorPreciosServiceClient::new(canal.clone());
        async move {
            let mut p = Peticion::new(CotizarRequest {
                tenant_id: tenant,
                ..Default::default()
            });
            if !token.is_empty() {
                p.metadata_mut()
                    .insert("authorization", format!("Bearer {token}").parse().unwrap());
            }
            c.cotizar(p).await.unwrap_err().code()
        }
    };
    let a = TENANT_A.to_string();
    Bateria {
        idp,
        valido: idp.servicio("svc-ventas"),
        sin_permiso: Some(idp.servicio("svc-compras")),
    }
    .ejecutar(|t| {
        let r = pedir(t, a.clone());
        async move {
            match r.await {
                // Autorizado: la petición está vacía.
                Code::InvalidArgument => Resultado::Aceptado,
                Code::Unauthenticated => Resultado::NoAutenticado,
                Code::PermissionDenied => Resultado::Prohibido,
                _ => Resultado::ErrorServidor,
            }
        }
    })
    .await;
    // Un usuario nunca elige su empresa, tenga el rol que tenga.
    let usuario = idp.firmar(&idp.usuario(TENANT_A, &["empresa-owner"]));
    assert_eq!(pedir(usuario, a.clone()).await, Code::PermissionDenied);
    let ventas = idp.firmar(&idp.servicio("svc-ventas"));
    for mal in ["", "x", "00000000-0000-0000-0000-000000000000"] {
        assert_eq!(
            pedir(ventas.clone(), mal.into()).await,
            Code::InvalidArgument
        );
    }
    // La verificación de la migración cotiza ventas del legado (R492).
    for (azp, espera) in [
        ("svc-migracion", Code::InvalidArgument),
        ("svc-reportes", Code::PermissionDenied),
    ] {
        let token = idp.firmar(&idp.servicio(azp));
        assert_eq!(pedir(token, a.clone()).await, espera, "{azp}");
    }
    let con = |azp: &str| -> tonic::metadata::MetadataValue<_> {
        format!("Bearer {}", idp.firmar(&idp.servicio(azp)))
            .parse()
            .unwrap()
    };
    let mut c = MotorPreciosServiceClient::new(canal.clone());
    for (azp, impuestos, snapshots) in [
        ("svc-compras", Code::InvalidArgument, Code::PermissionDenied),
        ("svc-reportes", Code::PermissionDenied, Code::Ok),
        ("svc-migracion", Code::PermissionDenied, Code::Ok),
    ] {
        let mut p = Peticion::new(CalcularImpuestosRequest {
            tenant_id: a.clone(),
            ..Default::default()
        });
        p.metadata_mut().insert("authorization", con(azp));
        assert_eq!(
            c.calcular_impuestos(p).await.unwrap_err().code(),
            impuestos,
            "{azp}"
        );
        // Todas las empresas: solo svc-migracion.
        let todas = match azp {
            "svc-migracion" => Code::Ok,
            _ => Code::PermissionDenied,
        };
        let desconocida = Uuid::now_v7().to_string();
        for (ids, espera) in [
            (vec![a.clone()], snapshots),
            (vec![], todas),
            (
                vec!["x".into()],
                if snapshots == Code::Ok {
                    Code::InvalidArgument
                } else {
                    snapshots
                },
            ),
            (
                vec![a.clone(), desconocida],
                if snapshots == Code::Ok {
                    Code::NotFound
                } else {
                    snapshots
                },
            ),
        ] {
            let mut p = Peticion::new(SolicitarSnapshotsRequest {
                tenant_ids: ids.clone(),
            });
            p.metadata_mut().insert("authorization", con(azp));
            let r = c.solicitar_snapshots(p).await;
            assert_eq!(
                r.as_ref().map_or_else(Status::code, |_| Code::Ok),
                espera,
                "{azp} {ids:?}"
            );
            if let Ok(r) = r {
                assert_eq!(r.into_inner().eventos_encolados, 1);
            }
        }
    }
}

/// Catálogo y Organización falsos: exigen el token y cuentan las empresas.
struct Falso;

fn con_token<T>(p: &Peticion<T>) -> Result<(), Status> {
    match p.metadata().get("authorization") {
        Some(t) if t == "Bearer token-de-servicio" => Ok(()),
        _ => Err(Status::unauthenticated("sin token")),
    }
}

#[tonic::async_trait]
impl OrganizacionService for Falso {
    async fn obtener_estado_tenant(
        &self,
        _: Peticion<organizacion::ObtenerEstadoTenantRequest>,
    ) -> Result<Response<organizacion::ObtenerEstadoTenantResponse>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn solicitar_snapshots(
        &self,
        p: Peticion<organizacion::SolicitarSnapshotsRequest>,
    ) -> Result<Response<organizacion::SolicitarSnapshotsResponse>, Status> {
        con_token(&p)?;
        let n = i32::try_from(p.get_ref().tenant_ids.len()).unwrap();
        Ok(Response::new(organizacion::SolicitarSnapshotsResponse {
            eventos_encolados: n,
        }))
    }
}

#[tonic::async_trait]
impl CatalogoService for Falso {
    type ListarProductosTenantStream =
        futures_util::stream::Empty<Result<catalogo::ListarProductosTenantResponse, Status>>;

    async fn obtener_productos(
        &self,
        _: Peticion<catalogo::ObtenerProductosRequest>,
    ) -> Result<Response<catalogo::ObtenerProductosResponse>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn listar_productos_tenant(
        &self,
        _: Peticion<catalogo::ListarProductosTenantRequest>,
    ) -> Result<Response<Self::ListarProductosTenantStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn solicitar_snapshots(
        &self,
        p: Peticion<catalogo::SolicitarSnapshotsRequest>,
    ) -> Result<Response<catalogo::SolicitarSnapshotsResponse>, Status> {
        con_token(&p)?;
        if p.get_ref().tenant_ids.contains(&TENANT_B.to_string()) {
            return Err(Status::not_found("tenant no encontrado"));
        }
        Ok(Response::new(catalogo::SolicitarSnapshotsResponse {
            eventos_encolados: 7,
        }))
    }
}

#[tokio::test]
async fn pide_los_snapshots_con_su_token() {
    let oyente = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", oyente.local_addr().unwrap());
    tokio::spawn(
        Server::builder()
            .add_service(CatalogoServiceServer::new(Falso))
            .add_service(OrganizacionServiceServer::new(Falso))
            .serve_with_incoming(TcpIncoming::from(oyente)),
    );
    let r = comun::catalogo::remotos(&url).await;
    let n = r.solicitar_snapshots(&[TENANT_A]).await.unwrap();
    assert_eq!(
        n,
        Encolados {
            catalogo: 7,
            organizacion: 1
        }
    );
    assert_eq!(
        n.to_string(),
        "snapshots encolados: organizacion=1 catalogo=7"
    );
    let e = r
        .solicitar_snapshots(&[TENANT_B])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.starts_with("Catálogo:") && e.contains("no encontrado"),
        "{e}"
    );
}

#[tokio::test]
async fn comandos_invalidos() {
    for args in [
        &["otro"][..],
        &["salud", "x"],
        &["replicas"],
        &["replicas", "-tenant", "x"],
    ] {
        let args: Vec<String> = args.iter().map(|&a| a.to_owned()).collect();
        assert!(precios::ejecutar(&args).await.is_err(), "{args:?}");
    }
}
