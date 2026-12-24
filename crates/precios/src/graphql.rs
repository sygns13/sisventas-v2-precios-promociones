//! Subgrafo de lectura (design §3.3; ADR-008). Lo llama solo el router, en
//! `POST /graphql`; el tenant sale siempre del token (PRE-R8).
//!
//! Errores (R165): `extensions.code` estable y mensaje sin detalles internos.

use std::time::Duration;

use async_graphql::{
    Context, EmptyMutation, EmptySubscription, Error, ErrorExtensions as _, InputValueError,
    InputValueResult, Object, Request, Response, Scalar, ScalarType, Schema, SimpleObject, Value,
};
use axum::{Extension, Json, extract::State};
use sqlx::PgPool;
use sv_plataforma::{auth::Principal, datos::TxTenant, tenant::TenantId};

/// Permiso de todas las consultas.
const LEER: &str = "precios:leer";
/// Límite de cada petición.
const LIMITE: Duration = Duration::from_secs(10);

/// Esquema del subgrafo.
pub type Esquema = Schema<Consultas, EmptyMutation, EmptySubscription>;

/// Crea el esquema sobre el pool del rol `precios_app`.
#[must_use]
pub fn esquema(pool: PgPool) -> Esquema {
    // Los límites de costo los pone el router; estos frenan un abuso directo.
    Schema::build(Consultas, EmptyMutation, EmptySubscription)
        .enable_federation()
        .limit_depth(12)
        .limit_complexity(1000)
        .data(pool)
        .finish()
}

/// `POST /graphql`; va detrás de `sv_plataforma::auth::autenticar`.
pub async fn atender(
    State(esquema): State<Esquema>,
    Extension(p): Extension<Principal>,
    Json(req): Json<Request>,
) -> Json<Response> {
    let r = tokio::time::timeout(LIMITE, esquema.execute(req.data(p))).await;
    Json(r.unwrap_or_else(|_| {
        tracing::error!("consulta GraphQL sin respuesta a tiempo");
        Response::from_errors(vec![
            interno().into_server_error(async_graphql::Pos::default()),
        ])
    }))
}

/// Decimal como string, sin ceros a la derecha (ADR-013).
#[derive(Clone, Copy, Debug)]
pub struct Decimal(pub rust_decimal::Decimal);

/// String decimal (ADR-013).
#[Scalar]
impl ScalarType for Decimal {
    fn parse(v: Value) -> InputValueResult<Self> {
        let Value::String(s) = &v else {
            return Err(InputValueError::expected_type(v));
        };
        Ok(Self(s.parse()?))
    }

    fn to_value(&self) -> Value {
        Value::String(self.0.normalize().to_string())
    }
}

/// Tope del descuento manual de un rol (PRE-R6).
#[derive(Clone, Debug, SimpleObject)]
pub struct TopeDescuento {
    /// Rol de empresa.
    rol: String,
    /// null = sin tope adicional.
    tope_porcentaje: Option<Decimal>,
}

/// Raíz de consultas.
pub struct Consultas;

#[Object(name = "Query")]
impl Consultas {
    /// Topes del descuento manual por rol (PRE-R6). Un rol ausente no tiene
    /// tope adicional.
    async fn politica_descuento(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Vec<TopeDescuento>> {
        let mut tx = abrir(ctx).await?;
        let filas: Vec<(String, Option<rust_decimal::Decimal>)> =
            sqlx::query_as("SELECT rol, tope_porcentaje FROM politica_descuento ORDER BY rol")
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| de_datos(&e))?;
        Ok(filas
            .into_iter()
            .map(|(rol, tope)| TopeDescuento {
                rol,
                tope_porcentaje: tope.map(Decimal),
            })
            .collect())
    }
}

/// Autoriza y abre la transacción de la empresa del token.
async fn abrir(ctx: &Context<'_>) -> async_graphql::Result<TxTenant> {
    let tenant = empresa(ctx)?;
    TxTenant::iniciar(ctx.data::<PgPool>()?, tenant)
        .await
        .map_err(|e| de_datos(&e))
}

fn empresa(ctx: &Context<'_>) -> async_graphql::Result<TenantId> {
    let p = ctx.data::<Principal>()?;
    p.autorizar(&[LEER])
        .and_then(|()| p.empresa())
        .map_err(|_| codigo("Permiso insuficiente.", "FORBIDDEN"))
}

fn de_datos(error: &sqlx::Error) -> Error {
    tracing::error!(%error, "error en el subgrafo");
    interno()
}

fn interno() -> Error {
    codigo("Error interno.", "INTERNAL")
}

fn codigo(mensaje: &str, codigo: &str) -> Error {
    Error::new(mensaje).extend_with(|_, e| e.set("code", codigo))
}
