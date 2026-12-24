//! Política de descuento manual: tope por rol (PRE-R6, H-PRE-04).

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};
use sqlx::PgPool;
use sv_plataforma::datos::TxTenant;

use crate::{
    error::{Campos, Error},
    listas::{Autor, decimal, texto},
};

/// Roles de empresa (`02` requirements §5.1).
const ROLES: [&str; 6] = [
    "empresa-owner",
    "empresa-admin",
    "vendedor",
    "cajero",
    "almacenero",
    "reportes-lectura",
];
/// Los que emiten ventas. Los demás no cuentan para el tope: si no, un vendedor
/// que además es almacenero quedaría sin límite.
const VENDEN: [&str; 4] = ["empresa-owner", "empresa-admin", "vendedor", "cajero"];

/// Tope de los roles limitados mientras la empresa no guarda su política.
fn inicial(rol: &str) -> Option<Decimal> {
    matches!(rol, "vendedor" | "cajero").then_some(Decimal::TEN)
}

/// Tope de un rol.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Tope {
    /// Rol de empresa.
    pub rol: String,
    /// Porcentaje; `None` = sin tope adicional.
    #[serde(deserialize_with = "obligatorio")]
    pub tope_porcentaje: Option<String>,
}

/// Admite `null`, pero no que falte el campo.
fn obligatorio<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Option::deserialize(d)
}

/// Cuerpo y respuesta de `PUT /politica-descuento`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PoliticaDescuento {
    /// Uno por rol.
    pub topes: Vec<Tope>,
}

/// Topes vigentes de una empresa, de los seis roles.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Topes(HashMap<&'static str, Option<Decimal>>);

impl Topes {
    /// Lee los de la empresa de la transacción; si nunca guardó su política,
    /// los iniciales.
    ///
    /// # Errors
    /// Los de la base.
    pub async fn leer(tx: &mut TxTenant) -> Result<Self, sqlx::Error> {
        let filas: Vec<(String, Option<Decimal>)> =
            sqlx::query_as("SELECT rol, tope_porcentaje FROM politica_descuento")
                .fetch_all(&mut **tx)
                .await?;
        Ok(Self::de(&filas))
    }

    fn de(filas: &[(String, Option<Decimal>)]) -> Self {
        Self(
            ROLES
                .into_iter()
                .map(|rol| {
                    let tope = if filas.is_empty() {
                        inicial(rol)
                    } else {
                        filas.iter().find(|(r, _)| r == rol).and_then(|(_, t)| *t)
                    };
                    (rol, tope)
                })
                .collect(),
        )
    }

    /// Los seis roles, en el orden de la matriz de permisos.
    pub fn todos(&self) -> impl Iterator<Item = (&'static str, Option<Decimal>)> + '_ {
        ROLES
            .into_iter()
            .map(|r| (r, self.0.get(r).copied().flatten()))
    }

    /// Tope para un usuario con esos roles: el más permisivo de los que venden
    /// (`None` = sin tope adicional). Sin ninguno que venda, 0.
    #[must_use]
    pub fn para<R: AsRef<str>>(&self, roles: &[R]) -> Option<Decimal> {
        let mut mayor = Decimal::ZERO;
        for r in roles.iter().map(AsRef::as_ref) {
            if VENDEN.contains(&r) {
                mayor = mayor.max(self.0.get(r).copied().flatten()?);
            }
        }
        Some(mayor)
    }

    fn vista(&self) -> PoliticaDescuento {
        PoliticaDescuento {
            topes: self
                .todos()
                .map(|(rol, t)| Tope {
                    rol: rol.into(),
                    tope_porcentaje: t.map(texto),
                })
                .collect(),
        }
    }
}

/// Reemplaza la política completa: un rol ausente queda sin tope adicional.
/// Guarda los seis roles, así una política vacía no vuelve a la inicial.
///
/// # Errors
/// [`Error::Validacion`] o los de la base.
pub async fn guardar(
    pool: &PgPool,
    a: &Autor,
    d: PoliticaDescuento,
) -> Result<PoliticaDescuento, Error> {
    let mut c = Campos::default();
    let mut filas: Vec<(String, Option<Decimal>)> = vec![];
    for (n, t) in d.topes.into_iter().enumerate() {
        if !ROLES.contains(&t.rol.as_str()) {
            c.agregar(format!("topes[{n}].rol"), "No es un rol de empresa.");
        } else if filas.iter().any(|(r, _)| *r == t.rol) {
            c.agregar(format!("topes[{n}].rol"), "El rol se repite.");
        }
        let tope = t.tope_porcentaje.as_deref().map(porcentaje);
        if tope == Some(None) {
            c.agregar(
                format!("topes[{n}].topePorcentaje"),
                "Debe ser un porcentaje de 0 a 100, con hasta 2 decimales, o null.",
            );
        }
        filas.push((t.rol, tope.flatten()));
    }
    c.terminar()?;
    let (roles, topes): (Vec<&str>, Vec<Option<Decimal>>) = ROLES
        .into_iter()
        .map(|rol| {
            let tope = filas.iter().find(|(r, _)| r == rol).and_then(|(_, t)| *t);
            (rol, tope)
        })
        .unzip();
    let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
    // En orden de rol: dos cambios simultáneos no se bloquean entre sí.
    sqlx::query(
        "INSERT INTO politica_descuento (tenant_id, rol, tope_porcentaje)
         SELECT $1, e.rol, e.tope FROM unnest($2::text[], $3::numeric[]) AS e (rol, tope) ORDER BY e.rol
         ON CONFLICT (tenant_id, rol) DO UPDATE SET tope_porcentaje = EXCLUDED.tope_porcentaje",
    )
    .bind(a.tenant.uuid())
    .bind(roles)
    .bind(topes)
    .execute(&mut *tx)
    .await?;
    let topes = Topes::leer(&mut tx).await?;
    tx.confirmar().await?;
    tracing::info!(tenant = %a.tenant, sub = a.sub, ?topes, "política de descuento cambiada");
    Ok(topes.vista())
}

fn porcentaje(s: &str) -> Option<Decimal> {
    decimal(s).filter(|v| v.scale() <= 2 && *v <= Decimal::ONE_HUNDRED)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use rust_decimal::dec;

    use super::*;

    #[test]
    fn tope_de_varios_roles() {
        let t = Topes::de(&[]);
        for (roles, espera) in [
            (&["vendedor"][..], Some(dec!(10))),
            (&["cajero"], Some(dec!(10))),
            (&["empresa-admin"], None),
            (&["empresa-owner", "vendedor"], None),
            // Un rol que no vende no quita el tope ni lo da.
            (&["vendedor", "almacenero"], Some(dec!(10))),
            (&["almacenero"], Some(dec!(0))),
            (&["otro"], Some(dec!(0))),
            (&[], Some(dec!(0))),
        ] {
            assert_eq!(t.para(roles), espera, "{roles:?}");
        }
        let t = Topes::de(&[
            ("vendedor".into(), Some(dec!(5))),
            ("cajero".into(), Some(dec!(15.5))),
        ]);
        assert_eq!(t.para(&["vendedor", "cajero"]), Some(dec!(15.5)));
        assert_eq!(t.para(&["empresa-admin"]), None);
    }

    #[test]
    fn porcentajes_del_contrato() {
        for s in ["0", "0.5", "10", "99.99", "100", "100.00"] {
            assert!(porcentaje(s).is_some(), "{s}");
        }
        for s in ["", "100.01", "101", "1.234", "-1", "05", "1e1", "10%"] {
            assert!(porcentaje(s).is_none(), "{s}");
        }
    }

    #[test]
    fn el_tope_es_obligatorio_aunque_sea_null() {
        let leer = |s: &str| serde_json::from_str::<Tope>(s);
        assert_eq!(
            leer(r#"{"rol":"cajero","topePorcentaje":null}"#)
                .unwrap()
                .tope_porcentaje,
            None
        );
        let e = leer(r#"{"rol":"cajero"}"#).unwrap_err().to_string();
        assert!(e.contains("missing field `topePorcentaje`"), "{e}");
    }
}
