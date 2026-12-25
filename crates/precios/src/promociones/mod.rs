//! Promociones (H-PRE-02): alta, cambios, pausa y eventos.
//!
//! `publicada` guarda lo último que se anunció. Cada comando y el job de
//! vigencia lo comparan con el estado, en la misma transacción que encola el
//! evento: así no se repite ni se pierde ninguno.

mod regla;
mod vigencia;

use std::cmp::Reverse;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgPool, types::Json};
use sv_plataforma::{
    datos::TxTenant,
    eventos::{EventoNuevo, SobreInvalido, encolar},
    tenant::TenantId,
};
use time::{OffsetDateTime, UtcOffset, serde::rfc3339};
use uuid::Uuid;

pub use vigencia::{Estado, Reloj, anunciar_vigencias, correr_vigencias};

use crate::{
    error::{Campos, Error},
    listas::{Autor, decimal, texto, validar_establecimientos, validar_nombre},
    remotos::Remotos,
};
use regla::Regla;

const PUBLICADA: &str = "pe.sisventas.precios.PromocionPublicada.v1";
const FINALIZADA: &str = "pe.sisventas.precios.PromocionFinalizada.v1";

/// Promoción. Misma forma en REST y en los eventos.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[allow(missing_docs)]
pub struct Promocion {
    pub id: Uuid,
    pub nombre: String,
    pub tipo: String,
    /// Según el tipo: `contratos/esquemas/promociones`.
    pub regla: Value,
    pub beneficio: Beneficio,
    #[serde(with = "rfc3339")]
    pub vigente_desde: OffsetDateTime,
    /// Exclusive.
    #[serde(with = "rfc3339")]
    pub vigente_hasta: OffsetDateTime,
    pub todos_establecimientos: bool,
    /// Vacío si es para todos.
    pub establecimiento_ids: Vec<Uuid>,
    pub estado: Estado,
    pub version: i32,
}

impl Promocion {
    /// Productos, categorías o marcas que reciben el beneficio.
    #[must_use]
    pub fn beneficiados(&self) -> Vec<Uuid> {
        serde_json::from_value(json!({"tipo": self.tipo, "regla": self.regla}))
            .map(|r: Regla| r.beneficiados())
            .unwrap_or_default()
    }
}

/// Descuento que otorga.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Beneficio {
    /// `PORCENTAJE` o `MONTO_UNITARIO`.
    pub tipo: String,
    /// Porcentaje, o soles por unidad base en la base de la lista (R419, R422).
    pub valor: String,
}

/// Datos editables (`PromocionDatos` del contrato).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[allow(missing_docs)]
pub struct PromocionDatos {
    pub nombre: String,
    pub tipo: String,
    pub regla: Value,
    pub beneficio: Beneficio,
    #[serde(with = "rfc3339")]
    pub vigente_desde: OffsetDateTime,
    #[serde(with = "rfc3339")]
    pub vigente_hasta: OffsetDateTime,
    #[serde(default = "si")]
    pub todos_establecimientos: bool,
    #[serde(default)]
    pub establecimiento_ids: Vec<Uuid>,
}

fn si() -> bool {
    true
}

/// Fila de `promociones`.
#[derive(sqlx::FromRow)]
struct Fila {
    id: Uuid,
    nombre: String,
    tipo: String,
    regla: Json<Value>,
    beneficio_tipo: String,
    beneficio_valor: Decimal,
    vigente_desde: OffsetDateTime,
    vigente_hasta: OffsetDateTime,
    pausada: bool,
    todos_establecimientos: bool,
    establecimiento_ids: Vec<Uuid>,
    publicada: bool,
    version: i32,
}

impl Fila {
    fn estado(&self, ahora: OffsetDateTime) -> Estado {
        Estado::en(self.pausada, self.vigente_desde, self.vigente_hasta, ahora)
    }

    fn vista(self, ahora: OffsetDateTime) -> Promocion {
        Promocion {
            estado: self.estado(ahora),
            id: self.id,
            nombre: self.nombre,
            tipo: self.tipo,
            regla: self.regla.0,
            beneficio: Beneficio {
                tipo: self.beneficio_tipo,
                valor: texto(self.beneficio_valor),
            },
            vigente_desde: self.vigente_desde,
            vigente_hasta: self.vigente_hasta,
            todos_establecimientos: self.todos_establecimientos,
            establecimiento_ids: self.establecimiento_ids,
            version: self.version,
        }
    }
}

/// Datos que ya cumplen las reglas que no dependen de la base.
struct Validos {
    regla: Regla,
    beneficio: Decimal,
}

/// Crea una promoción. Un producto de la regla que aún no llegó por eventos se
/// pide a Catálogo.
///
/// # Errors
/// [`Error::Validacion`], [`Error::Catalogo`] o los de la base.
pub async fn crear(
    pool: &PgPool,
    catalogo: &Remotos,
    a: &Autor,
    mut d: PromocionDatos,
    reloj: Reloj,
) -> Result<Promocion, Error> {
    let v = validar(&mut d)?;
    v.regla.traer_productos(pool, catalogo, a).await?;
    let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
    let ahora = reloj.ahora(&mut tx).await?;
    let mut c = Campos::default();
    validar_establecimientos(&mut tx, &mut d.establecimiento_ids, &[], &mut c).await?;
    v.regla.validar_referencias(&mut tx, None, &mut c).await?;
    if d.vigente_hasta <= ahora {
        c.agregar("vigenteHasta", "Ya pasó: la promoción nacería vencida.");
    }
    c.terminar()?;
    let id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO promociones (id, tenant_id, nombre, tipo, regla, beneficio_tipo, beneficio_valor, vigente_desde,
                vigente_hasta, todos_establecimientos, creado_por, actualizado_por)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)",
    )
    .bind(id)
    .bind(a.tenant.uuid())
    .bind(&d.nombre)
    .bind(&d.tipo)
    .bind(Json(v.regla.contenido()?))
    .bind(&d.beneficio.tipo)
    .bind(v.beneficio)
    .bind(d.vigente_desde)
    .bind(d.vigente_hasta)
    .bind(d.todos_establecimientos)
    .bind(&a.sub)
    .execute(&mut *tx)
    .await?;
    asignar(&mut tx, id, &d.establecimiento_ids).await?;
    terminar(tx, id, ahora).await
}

/// Reemplaza la promoción; conserva la pausa. Una vencida se puede extender.
///
/// # Errors
/// [`Error::NoEncontrado`], [`Error::Version`], [`Error::Validacion`],
/// [`Error::Catalogo`] o los de la base.
pub async fn modificar(
    pool: &PgPool,
    catalogo: &Remotos,
    a: &Autor,
    (id, version): (Uuid, i32),
    mut d: PromocionDatos,
    reloj: Reloj,
) -> Result<Promocion, Error> {
    let v = validar(&mut d)?;
    v.regla.traer_productos(pool, catalogo, a).await?;
    let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
    let (previa, ahora) = bloquear(&mut tx, id, Some(version), reloj).await?;
    let mut c = Campos::default();
    let previos = &previa.establecimiento_ids;
    validar_establecimientos(&mut tx, &mut d.establecimiento_ids, previos, &mut c).await?;
    let regla_previa: Regla =
        serde_json::from_value(json!({"tipo": previa.tipo, "regla": previa.regla.0}))
            .map_err(|e| Error::Interno(e.into()))?;
    v.regla
        .validar_referencias(&mut tx, Some(&regla_previa), &mut c)
        .await?;
    if previa.estado(ahora) == Estado::Activa && d.vigente_desde > ahora {
        // Dejaría de regir sin haber terminado: no hay evento para eso.
        c.agregar(
            "vigenteDesde",
            "La promoción ya rige: no puede pasar a una fecha futura. Páusela o cree otra.",
        );
    }
    c.terminar()?;
    sqlx::query(
        "UPDATE promociones
            SET nombre = $2, tipo = $3, regla = $4, beneficio_tipo = $5, beneficio_valor = $6, vigente_desde = $7,
                vigente_hasta = $8, todos_establecimientos = $9, version = version + 1, actualizado_en = now(),
                actualizado_por = $10
          WHERE id = $1",
    )
    .bind(id)
    .bind(&d.nombre)
    .bind(&d.tipo)
    .bind(Json(v.regla.contenido()?))
    .bind(&d.beneficio.tipo)
    .bind(v.beneficio)
    .bind(d.vigente_desde)
    .bind(d.vigente_hasta)
    .bind(d.todos_establecimientos)
    .bind(&a.sub)
    .execute(&mut *tx)
    .await?;
    asignar(&mut tx, id, &d.establecimiento_ids).await?;
    terminar(tx, id, ahora).await
}

/// Pausa o reanuda. Repetirlo no cambia nada.
///
/// # Errors
/// [`Error::NoEncontrado`], [`Error::Validacion`] si ya venció, o los de la base.
pub async fn pausar(
    pool: &PgPool,
    a: &Autor,
    id: Uuid,
    pausada: bool,
    reloj: Reloj,
) -> Result<(), Error> {
    let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
    let (previa, ahora) = bloquear(&mut tx, id, None, reloj).await?;
    if previa.estado(ahora) == Estado::Vencida {
        return Err(Error::campo("vigenteHasta", "La promoción ya venció."));
    }
    if previa.pausada == pausada {
        return Ok(());
    }
    sqlx::query(
        "UPDATE promociones SET pausada = $2, version = version + 1, actualizado_en = now(), actualizado_por = $3
          WHERE id = $1",
    )
    .bind(id)
    .bind(pausada)
    .bind(&a.sub)
    .execute(&mut *tx)
    .await?;
    terminar(tx, id, ahora).await?;
    Ok(())
}

macro_rules! select_promocion {
    ($resto:literal) => {
        concat!(
            "SELECT p.id, p.nombre, p.tipo, p.regla, p.beneficio_tipo, p.beneficio_valor, p.vigente_desde,
                    p.vigente_hasta, p.pausada, p.todos_establecimientos, p.publicada, p.version,
                    ARRAY(SELECT e.establecimiento_id FROM promocion_establecimientos e
                           WHERE e.promocion_id = p.id ORDER BY 1) AS establecimiento_ids
               FROM promociones p ",
            $resto
        )
    };
}

async fn leer(tx: &mut TxTenant, id: Uuid) -> Result<Fila, Error> {
    sqlx::query_as(select_promocion!("WHERE p.id = $1"))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NoEncontrado)
}

/// Todas las de la empresa, con su estado en este momento.
pub(crate) async fn todas(tx: &mut TxTenant) -> Result<Vec<Promocion>, sqlx::Error> {
    let ahora = Reloj::Base.ahora(tx).await?;
    let filas: Vec<Fila> = sqlx::query_as(select_promocion!("ORDER BY p.id"))
        .fetch_all(&mut **tx)
        .await?;
    Ok(filas.into_iter().map(|f| f.vista(ahora)).collect())
}

/// Las de la empresa, con su estado en este momento: primero las que terminan
/// más tarde. `estado` sin valor = todas.
///
/// # Errors
/// Los de la base.
pub async fn listar(
    pool: &PgPool,
    tenant: TenantId,
    estado: Option<Estado>,
) -> Result<Vec<Promocion>, sqlx::Error> {
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    let mut r = todas(&mut tx).await?;
    r.retain(|p| estado.is_none_or(|e| p.estado == e));
    r.sort_by_key(|p| Reverse((p.vigente_hasta, p.id)));
    Ok(r)
}

/// Las pedidas que existen, con su estado en este momento.
///
/// # Errors
/// Los de la base.
pub async fn por_ids(
    pool: &PgPool,
    tenant: TenantId,
    ids: &[Uuid],
) -> Result<Vec<Promocion>, sqlx::Error> {
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    let ahora = Reloj::Base.ahora(&mut tx).await?;
    let filas: Vec<Fila> = sqlx::query_as(select_promocion!("WHERE p.id = ANY($1)"))
        .bind(ids)
        .fetch_all(&mut *tx)
        .await?;
    Ok(filas.into_iter().map(|f| f.vista(ahora)).collect())
}

/// Lee la promoción para cambiarla, comprueba la versión y la pone al día: si
/// empezó o terminó y el job aún no lo anunció, lo anuncia antes.
async fn bloquear(
    tx: &mut TxTenant,
    id: Uuid,
    version: Option<i32>,
    reloj: Reloj,
) -> Result<(Fila, OffsetDateTime), Error> {
    let f: Fila = sqlx::query_as(select_promocion!("WHERE p.id = $1 FOR UPDATE OF p"))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NoEncontrado)?;
    if version.is_some_and(|v| v != f.version) {
        return Err(Error::Version);
    }
    let ahora = reloj.ahora(&mut *tx).await?;
    if vigencia::saldar(tx, Some(id), ahora).await?.is_empty() {
        return Ok((f, ahora));
    }
    let e = evento(&leer(tx, id).await?.vista(ahora))?;
    encolar(tx, e).await?;
    Ok((leer(tx, id).await?, ahora))
}

/// Anuncia el cambio, si rige o si dejó de regir, y confirma. Devuelve cómo quedó.
async fn terminar(mut tx: TxTenant, id: Uuid, ahora: OffsetDateTime) -> Result<Promocion, Error> {
    let f = leer(&mut tx, id).await?;
    let antes = f.publicada;
    let p = f.vista(ahora);
    let activa = p.estado == Estado::Activa;
    if activa || antes {
        encolar(&mut tx, evento(&p)?).await?;
    }
    if activa != antes {
        sqlx::query("UPDATE promociones SET publicada = $2 WHERE id = $1")
            .bind(id)
            .bind(activa)
            .execute(&mut *tx)
            .await?;
    }
    tx.confirmar().await?;
    Ok(p)
}

/// `PromocionPublicada` si está activa; si no, `PromocionFinalizada`.
fn evento(p: &Promocion) -> Result<EventoNuevo, SobreInvalido> {
    let tipo = match p.estado {
        Estado::Activa => PUBLICADA,
        _ => FINALIZADA,
    };
    EventoNuevo::nuevo(tipo, p.id, p.version.into(), p)
}

async fn asignar(tx: &mut TxTenant, id: Uuid, establecimientos: &[Uuid]) -> Result<(), Error> {
    sqlx::query("DELETE FROM promocion_establecimientos WHERE promocion_id = $1")
        .bind(id)
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        "INSERT INTO promocion_establecimientos (tenant_id, promocion_id, establecimiento_id)
         SELECT $1, $2, e FROM unnest($3::uuid[]) AS e",
    )
    .bind(tx.tenant().uuid())
    .bind(id)
    .bind(establecimientos)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Reglas que no necesitan la base. Deja las fechas en UTC y en microsegundos,
/// como las guarda PostgreSQL.
fn validar(d: &mut PromocionDatos) -> Result<Validos, Error> {
    let mut c = Campos::default();
    validar_nombre(&mut d.nombre, &mut c);
    let regla = Regla::leer(&d.tipo, &d.regla, &mut c)?;
    let beneficio = decimal(&d.beneficio.valor).filter(|v| *v > Decimal::ZERO);
    match d.beneficio.tipo.as_str() {
        "PORCENTAJE" if beneficio.is_some_and(|v| v > Decimal::ONE_HUNDRED) => {
            c.agregar("beneficio.valor", "No puede pasar de 100 %.");
        }
        "PORCENTAJE" | "MONTO_UNITARIO" => {}
        _ => c.agregar("beneficio.tipo", "Debe ser PORCENTAJE o MONTO_UNITARIO."),
    }
    if beneficio.is_none() {
        c.agregar(
            "beneficio.valor",
            "Debe ser un decimal > 0, con hasta 12 enteros y 6 decimales.",
        );
    }
    let mut fechas = true;
    for (campo, f) in [
        ("vigenteDesde", &mut d.vigente_desde),
        ("vigenteHasta", &mut d.vigente_hasta),
    ] {
        let utc = f
            .checked_to_offset(UtcOffset::UTC)
            .filter(|t| (2000..3000).contains(&t.year()))
            .and_then(|t| {
                t.replace_nanosecond(t.microsecond().saturating_mul(1000))
                    .ok()
            });
        if let Some(t) = utc {
            *f = t;
        } else {
            fechas = false;
            c.agregar(campo, "Fecha fuera de rango.");
        }
    }
    if fechas && d.vigente_hasta <= d.vigente_desde {
        c.agregar("vigenteHasta", "Debe ser posterior a vigenteDesde.");
    }
    match (d.todos_establecimientos, d.establecimiento_ids.is_empty()) {
        (true, false) => c.agregar(
            "establecimientoIds",
            "Debe ir vacío si la promoción es para todos los establecimientos.",
        ),
        (false, true) => c.agregar("establecimientoIds", "Elija al menos un establecimiento."),
        _ => {}
    }
    c.terminar()?;
    match (regla, beneficio) {
        (Some(regla), Some(beneficio)) => Ok(Validos { regla, beneficio }),
        // Sin error por campo, los dos existen.
        _ => Err(Error::Interno("promoción sin regla o beneficio".into())),
    }
}
