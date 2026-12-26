//! Subgrafo de lectura (design §3.3; ADR-008). Lo llama solo el router, en
//! `POST /graphql`; el tenant sale siempre del token (PRE-R8).
//!
//! Errores (R165): `extensions.code` estable y mensaje sin detalles internos.
//! Lo que se pide para cada fila de una página va por [`cargadores`]: una
//! consulta SQL por página.

mod cargadores;
mod tipos;

use std::{sync::Arc, time::Duration};

use async_graphql::{
    Context, EmptyMutation, EmptySubscription, Error, ErrorExtensions as _, ID, Object, Request,
    Response, Schema, dataloader::DataLoader,
};
use axum::{Extension, Json, extract::State};
use sv_plataforma::{ErrorCaja, auth::Principal, datos::TxTenant, tenant::TenantId};
use tracing::Instrument as _;
use uuid::Uuid;

use crate::{
    condiciones::{self, Condiciones},
    cotizacion::Cotizador,
    descuentos::Topes,
    error,
    listas::{self, Filtro},
    promociones, simulador,
};
use cargadores::Cargador;
use tipos::{
    DatosSimulacion, EstadoPromocion, ItemListaPagina, Lista, Nulo, Producto, ProductoUnidad,
    Promocion, Simulacion, TopeDescuento,
};

/// Permiso de todas las consultas.
const LEER: &str = "precios:leer";
/// Límite de cada petición.
const LIMITE: Duration = Duration::from_secs(10);
/// Lo que un lote espera a que las demás filas pidan lo suyo.
const ESPERA: Duration = Duration::from_millis(1);
/// Ítems por página (R351).
const MAX_TAMANO: i32 = 100;

/// Esquema del subgrafo.
pub type Esquema = Schema<Consultas, EmptyMutation, EmptySubscription>;

/// Crea el esquema, sin datos: los pone [`Subgrafo`].
#[must_use]
pub fn esquema() -> Esquema {
    // Los límites de costo los pone el router; estos frenan un abuso directo.
    Schema::build(Consultas, EmptyMutation, EmptySubscription)
        .enable_federation()
        .limit_depth(12)
        .limit_complexity(1000)
        .finish()
}

/// Esquema y de dónde salen sus datos.
#[derive(Clone)]
pub struct Subgrafo {
    esquema: Esquema,
    cotizador: Arc<Cotizador>,
}

impl Subgrafo {
    /// Con el cálculo, el pool y la caché de `cotizador`.
    #[must_use]
    pub fn nuevo(cotizador: Cotizador) -> Self {
        Self {
            esquema: esquema(),
            cotizador: Arc::new(cotizador),
        }
    }
}

/// Cambia, como `Extension`, la espera de cada lote ([`ESPERA`]). Es para las
/// pruebas que cuentan consultas: con la CPU ocupada, las filas de una página no
/// siempre piden en 1 ms y el lote sale en dos.
#[derive(Clone, Copy, Debug)]
pub struct EsperaLote(pub Duration);

/// `POST /graphql`; va detrás de `sv_plataforma::auth::autenticar`.
pub async fn atender(
    State(s): State<Subgrafo>,
    Extension(p): Extension<Principal>,
    espera: Option<Extension<EsperaLote>>,
    Json(mut req): Json<Request>,
) -> Json<Response> {
    if let Ok(tenant) = p.empresa() {
        // Uno por petición: es de una sola empresa.
        let c = Cargador::nuevo(&s.cotizador, tenant);
        let lotes = DataLoader::new(c, |f| tokio::spawn(f.in_current_span()));
        req = req.data(lotes.delay(espera.map_or(ESPERA, |Extension(e)| e.0)));
    }
    let req = req.data(p).data(Arc::clone(&s.cotizador));
    let r = tokio::time::timeout(LIMITE, s.esquema.execute(req)).await;
    Json(r.unwrap_or_else(|_| {
        tracing::error!("consulta GraphQL sin respuesta a tiempo");
        Response::from_errors(vec![
            interno().into_server_error(async_graphql::Pos::default()),
        ])
    }))
}

/// Raíz de consultas.
pub struct Consultas;

#[Object(name = "Query")]
impl Consultas {
    /// activo sin valor = todas.
    async fn listas_precios(
        &self,
        ctx: &Context<'_>,
        activo: Option<bool>,
    ) -> async_graphql::Result<Vec<Lista>> {
        let (tenant, c) = datos(ctx)?;
        let r = listas::listar(&c.pool, tenant, activo).await;
        Ok(r.map_err(fallo)?.into_iter().map(Lista).collect())
    }

    /// Precios propios de la lista, por código de producto. buscar: palabras del
    /// código o del nombre, sin tildes. pagina empieza en 0; tamano, hasta 100.
    async fn items_lista(
        &self,
        ctx: &Context<'_>,
        lista_id: ID,
        buscar: Option<String>,
        categoria_id: Option<ID>,
        #[graphql(default = 0)] pagina: Option<i32>,
        #[graphql(default = 50)] tamano: Option<i32>,
    ) -> async_graphql::Result<ItemListaPagina> {
        let (tenant, c) = datos(ctx)?;
        let (pagina, tamano) = (pagina.unwrap_or(0), tamano.unwrap_or(50));
        if !(1..=MAX_TAMANO).contains(&tamano) {
            return Err(entrada(&format!("tamano: de 1 a {MAX_TAMANO}.")));
        }
        let filtro = Filtro {
            buscar: buscar.unwrap_or_default(),
            categoria: uuid_opcional("categoriaId", categoria_id.as_ref())?,
            pagina: u32::try_from(pagina).map_err(|_| entrada("pagina: desde 0."))?,
            tamano: tamano.unsigned_abs(),
        };
        let lista = uuid("listaId", &lista_id)?;
        let r = listas::items(&c.pool, tenant, lista, &filtro)
            .await
            .map_err(de_comando)?;
        let condiciones = de_hoy(c, tenant).await.map_err(fallo)?;
        Ok(ItemListaPagina::nueva(r, &condiciones, (pagina, tamano)))
    }

    /// estado sin valor = todas.
    async fn promociones(
        &self,
        ctx: &Context<'_>,
        estado: Option<EstadoPromocion>,
    ) -> async_graphql::Result<Vec<Promocion>> {
        let (tenant, c) = datos(ctx)?;
        let r = promociones::listar(&c.pool, tenant, estado.map(Into::into)).await;
        Ok(r.map_err(fallo)?.into_iter().map(Promocion).collect())
    }

    /// Topes del descuento manual de los seis roles (PRE-R6). Mientras la
    /// empresa no guarda su política, los iniciales.
    async fn politica_descuento(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Vec<TopeDescuento>> {
        let (tenant, c) = datos(ctx)?;
        let mut tx = TxTenant::iniciar(&c.pool, tenant).await.map_err(fallo)?;
        let topes = Topes::leer(&mut tx).await.map_err(fallo)?;
        Ok(topes.todos().map(TopeDescuento::from).collect())
    }

    /// Precio de un producto con el cálculo de la venta (H-PRE-05).
    async fn simular(&self, ctx: &Context<'_>, datos: DatosSimulacion) -> Nulo<Simulacion> {
        Some(calcular(ctx, datos).await)
    }

    #[graphql(entity)]
    async fn producto(&self, ctx: &Context<'_>, id: ID) -> async_graphql::Result<Producto> {
        datos(ctx)?;
        Ok(Producto { id })
    }

    #[graphql(entity)]
    async fn producto_unidad(
        &self,
        ctx: &Context<'_>,
        id: ID,
    ) -> async_graphql::Result<ProductoUnidad> {
        datos(ctx)?;
        Ok(ProductoUnidad { id })
    }
}

async fn calcular(ctx: &Context<'_>, d: DatosSimulacion) -> async_graphql::Result<Simulacion> {
    let (tenant, c) = datos(ctx)?;
    let r = simulador::simular(c, tenant, d.leer()?).await;
    r.map(Into::into).map_err(de_comando)
}

/// Tasas de hoy, para los precios unitarios.
async fn de_hoy(c: &Cotizador, tenant: TenantId) -> Result<Condiciones, ErrorCaja> {
    let consulta = condiciones::Consulta {
        establecimiento: None,
        fecha: listas::hoy(),
        roles: &[],
    };
    let ahora = time::OffsetDateTime::now_utc();
    c.condiciones.consultar(tenant, consulta, ahora).await
}

/// Autoriza; da la empresa del token y de dónde leer.
fn datos<'a>(ctx: &Context<'a>) -> async_graphql::Result<(TenantId, &'a Cotizador)> {
    let p = ctx.data::<Principal>()?;
    let tenant = p
        .autorizar(&[LEER])
        .and_then(|()| p.empresa())
        .map_err(|_| codigo("Permiso insuficiente.", "FORBIDDEN"))?;
    Ok((tenant, ctx.data::<Arc<Cotizador>>()?))
}

/// Autoriza y da los cargadores de la petición.
fn cargador<'a>(ctx: &Context<'a>) -> async_graphql::Result<&'a DataLoader<Cargador>> {
    datos(ctx)?;
    ctx.data()
}

fn uuid(campo: &str, id: &ID) -> async_graphql::Result<Uuid> {
    Uuid::parse_str(id).map_err(|_| entrada(&format!("{campo}: debe ser un UUID.")))
}

fn uuid_opcional(campo: &str, id: Option<&ID>) -> async_graphql::Result<Option<Uuid>> {
    id.map(|id| uuid(campo, id)).transpose()
}

/// Error de un comando compartido con el REST.
fn de_comando(e: error::Error) -> Error {
    use error::Error as E;
    match e {
        E::Validacion(c) => entrada(&c.resumen()),
        E::Peticion(m) => entrada(m),
        E::Calculo {
            codigo: c, mensaje, ..
        } => codigo(mensaje, &c),
        E::NoEncontrado => codigo("Recurso no encontrado.", "NOT_FOUND"),
        E::Auth(_) => codigo("Permiso insuficiente.", "FORBIDDEN"),
        E::Catalogo(error) => {
            tracing::warn!(%error, "Catálogo no disponible");
            codigo(
                "No se pudo consultar a Catálogo. Vuelva a intentarlo.",
                "UNAVAILABLE",
            )
        }
        E::Interno(e) => fallo(e),
        E::Grande | E::Version => interno(),
    }
}

/// El detalle solo va al log.
fn fallo(e: impl Into<ErrorCaja>) -> Error {
    tracing::error!(error = %e.into(), "error en el subgrafo");
    interno()
}

fn entrada(mensaje: &str) -> Error {
    codigo(mensaje, "BAD_USER_INPUT")
}

fn interno() -> Error {
    codigo("Error interno.", "INTERNAL")
}

fn codigo(mensaje: &str, codigo: &str) -> Error {
    Error::new(mensaje).extend_with(|_, e| e.set("code", codigo))
}
