//! `r_tasas`, `r_establecimientos` y `r_tenant`.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::types::Json;
use sv_plataforma::{
    datos::TxTenant,
    eventos::{ErrorManejador, Evento, Manejador},
};
use time::Date;
use uuid::Uuid;

use super::desconocido;

const TASAS: &str = "pe.sisventas.organizacion.TasasImpuestoActualizadas.v1";
const MODULOS: &str = "pe.sisventas.organizacion.ModulosEmpresaActualizados.v1";
const ESTABLECIMIENTO: &str = "pe.sisventas.organizacion.EstablecimientoActualizado.v1";
const SNAPSHOT: &str = "pe.sisventas.organizacion.OrganizacionSnapshot.v1";

pub(super) const TIPOS: [&str; 4] = [TASAS, MODULOS, ESTABLECIMIENTO, SNAPSHOT];

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Tasa {
    id: Uuid,
    codigo_tributo: String,
    nombre: String,
    porcentaje: Decimal,
    vigente_desde: Date,
    vigente_hasta: Option<Date>,
    predeterminada: bool,
    version: i32,
}

#[derive(Deserialize, Serialize)]
struct Establecimiento {
    id: Uuid,
    codigo: String,
    nombre: String,
    activo: bool,
    version: i32,
}

#[derive(Deserialize)]
struct Modulos {
    promociones: bool,
    version: i32,
}

#[derive(Deserialize)]
struct EventoTasas {
    tasas: Vec<Tasa>,
}

#[derive(Deserialize)]
struct EventoModulos {
    modulos: Modulos,
}

#[derive(Deserialize)]
struct Snapshot {
    establecimientos: Vec<Establecimiento>,
    tasas: Vec<Tasa>,
    modulos: Modulos,
}

/// Aplica los eventos de Organización.
#[derive(Clone, Copy, Debug)]
pub struct Organizacion;

impl Manejador for Organizacion {
    async fn manejar(&self, tx: &mut TxTenant, e: &Evento) -> Result<(), ErrorManejador> {
        match e.tipo.as_str() {
            TASAS => tasas(tx, e.leer::<EventoTasas>()?.tasas).await,
            MODULOS => modulos(tx, &e.leer::<EventoModulos>()?.modulos).await,
            ESTABLECIMIENTO => establecimientos(tx, vec![e.leer()?]).await,
            SNAPSHOT => {
                let s: Snapshot = e.leer()?;
                establecimientos(tx, s.establecimientos).await?;
                tasas(tx, s.tasas).await?;
                modulos(tx, &s.modulos).await
            }
            otro => Err(desconocido(otro)),
        }
    }
}

async fn tasas(tx: &mut TxTenant, tasas: Vec<Tasa>) -> Result<(), ErrorManejador> {
    sqlx::query(
        r#"INSERT INTO r_tasas (tenant_id, id, codigo_tributo, nombre, porcentaje, vigente_desde, vigente_hasta,
                                predeterminada, version)
           SELECT $1, t.id, t."codigoTributo", t.nombre, t.porcentaje, t."vigenteDesde", t."vigenteHasta",
                  t.predeterminada, t.version
             FROM jsonb_to_recordset($2) AS t(id uuid, "codigoTributo" text, nombre text, porcentaje numeric,
                  "vigenteDesde" date, "vigenteHasta" date, predeterminada boolean, version integer)
            ORDER BY t.id
           ON CONFLICT (tenant_id, id) DO UPDATE
             SET codigo_tributo = EXCLUDED.codigo_tributo, nombre = EXCLUDED.nombre,
                 porcentaje = EXCLUDED.porcentaje, vigente_desde = EXCLUDED.vigente_desde,
                 vigente_hasta = EXCLUDED.vigente_hasta, predeterminada = EXCLUDED.predeterminada,
                 version = EXCLUDED.version
           WHERE r_tasas.version < EXCLUDED.version"#,
    )
    .bind(tx.tenant().uuid())
    .bind(Json(tasas))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn establecimientos(
    tx: &mut TxTenant,
    establecimientos: Vec<Establecimiento>,
) -> Result<(), ErrorManejador> {
    sqlx::query(
        "INSERT INTO r_establecimientos (tenant_id, id, codigo, nombre, activo, version)
         SELECT $1, e.id, e.codigo, e.nombre, e.activo, e.version
           FROM jsonb_to_recordset($2) AS e(id uuid, codigo text, nombre text, activo boolean, version integer)
          ORDER BY e.id
         ON CONFLICT (tenant_id, id) DO UPDATE
           SET codigo = EXCLUDED.codigo, nombre = EXCLUDED.nombre, activo = EXCLUDED.activo,
               version = EXCLUDED.version
         WHERE r_establecimientos.version < EXCLUDED.version",
    )
    .bind(tx.tenant().uuid())
    .bind(Json(establecimientos))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn modulos(tx: &mut TxTenant, m: &Modulos) -> Result<(), ErrorManejador> {
    sqlx::query(
        "INSERT INTO r_tenant (tenant_id, promociones_on, version) VALUES ($1, $2, $3)
         ON CONFLICT (tenant_id) DO UPDATE
           SET promociones_on = EXCLUDED.promociones_on, version = EXCLUDED.version
         WHERE r_tenant.version < EXCLUDED.version",
    )
    .bind(tx.tenant().uuid())
    .bind(m.promociones)
    .bind(m.version)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
