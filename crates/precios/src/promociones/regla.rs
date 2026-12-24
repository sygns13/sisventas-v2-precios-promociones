//! Regla de una promoción: forma según el tipo (JSON Schema de
//! `contratos/esquemas/promociones`, design §3.4) y referencias a Catálogo.

use std::{collections::BTreeSet, sync::LazyLock};

use jsonschema::{Validator, error::ValidationErrorKind, paths::LocationSegment};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;
use sv_plataforma::{ErrorCaja, datos::TxTenant};
use uuid::Uuid;

use crate::{
    error::{Campos, Error},
    listas::{Autor, decimal, texto},
    remotos::Remotos,
    replicas,
};

macro_rules! esquemas {
    ($($tipo:literal => $archivo:literal),+) => {
        [$(($tipo, include_str!(concat!(
            "../../../../contratos/esquemas/promociones/", $archivo, ".v1.schema.json"
        )))),+]
    };
}

static ESQUEMAS: LazyLock<Result<Vec<(&str, Validator)>, String>> = LazyLock::new(|| {
    esquemas!["VOLUMEN" => "volumen", "COMBO" => "combo", "CATEGORIA" => "categoria", "MARCA" => "marca",
              "PRODUCTO" => "producto"]
    .into_iter()
    .map(|(tipo, texto)| {
        let v = serde_json::from_str(texto).map_err(|e| format!("{tipo}: {e}"))?;
        jsonschema::options()
            .should_validate_formats(true)
            .build(&v)
            .map(|v| (tipo, v))
            .map_err(|e| format!("{tipo}: {e}"))
    })
    .collect()
});

/// Ids por regla: el evento la lleva completa y NATS admite hasta 1 MB.
const MAX_IDS: usize = 1000;

/// Regla ya validada. Los ids quedan en su forma canónica: el motor los compara
/// como texto.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(
    tag = "tipo",
    content = "regla",
    rename_all = "UPPERCASE",
    rename_all_fields = "camelCase"
)]
pub(super) enum Regla {
    Volumen {
        producto_id: Uuid,
        cantidad_minima_base: String,
    },
    Combo {
        producto_beneficiado_id: Uuid,
        requiere_productos: Vec<Uuid>,
        requiere_todos: bool,
    },
    Categoria {
        categoria_ids: Vec<Uuid>,
    },
    Marca {
        marca_ids: Vec<Uuid>,
    },
    Producto {
        producto_ids: Vec<Uuid>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Clase {
    Producto,
    Categoria,
    Marca,
}

impl Regla {
    /// Valida la forma. `None` si agregó errores a `c`.
    pub(super) fn leer(tipo: &str, regla: &Value, c: &mut Campos) -> Result<Option<Self>, Error> {
        let esquemas = ESQUEMAS
            .as_ref()
            .map_err(|e| Error::Interno(ErrorCaja::from(e.as_str())))?;
        let Some((_, esquema)) = esquemas.iter().find(|(t, _)| *t == tipo) else {
            c.agregar(
                "tipo",
                "Debe ser VOLUMEN, COMBO, CATEGORIA, MARCA o PRODUCTO.",
            );
            return Ok(None);
        };
        let mut valida = true;
        for e in esquema.iter_errors(regla) {
            valida = false;
            let mut campo = "regla".to_owned();
            for s in e.instance_path().iter() {
                campo.push_str(&match s {
                    LocationSegment::Property(p) => format!(".{p}"),
                    LocationSegment::Index(n) => format!("[{n}]"),
                });
            }
            match e.kind() {
                ValidationErrorKind::Required { property } => c.agregar(
                    format!("{campo}.{}", property.as_str().unwrap_or_default()),
                    "Es obligatorio.",
                ),
                ValidationErrorKind::AdditionalProperties { unexpected } => {
                    for p in unexpected {
                        c.agregar(format!("{campo}.{p}"), "Campo no permitido.");
                    }
                }
                ValidationErrorKind::MinItems { .. } => c.agregar(campo, "Elija al menos uno."),
                ValidationErrorKind::UniqueItems => c.agregar(campo, "Hay ids repetidos."),
                _ => c.agregar(campo, "Valor inválido."),
            }
        }
        if !valida {
            return Ok(None);
        }
        let mut r: Self = serde_json::from_value(json!({"tipo": tipo, "regla": regla}))
            .map_err(|e| Error::Interno(e.into()))?;
        match &mut r {
            Self::Volumen {
                cantidad_minima_base: n,
                ..
            } => {
                if let Some(d) = decimal(n) {
                    *n = texto(d);
                }
            }
            Self::Combo {
                producto_beneficiado_id: b,
                requiere_productos,
                ..
            } if requiere_productos.contains(b) => {
                // El motor no lo cuenta como "otro" producto del pedido.
                c.agregar(
                    "regla.requiereProductos",
                    "El producto beneficiado no puede ser también un requisito.",
                );
                return Ok(None);
            }
            _ => {}
        }
        let (_, refs) = r.referencias();
        if let Some((campo, _)) = refs.first().filter(|_| refs.len() > MAX_IDS) {
            let lista = campo.split('[').next().unwrap_or_default();
            c.agregar(lista, format!("Hasta {MAX_IDS} ids por regla."));
            return Ok(None);
        }
        Ok(Some(r))
    }

    /// Solo el campo `regla`, como se guarda y se publica.
    pub(super) fn contenido(&self) -> Result<Value, Error> {
        serde_json::to_value(self)
            .map(|mut v| v.get_mut("regla").map(Value::take).unwrap_or_default())
            .map_err(|e| Error::Interno(e.into()))
    }

    /// Ids que menciona, con su campo.
    fn referencias(&self) -> (Clase, Vec<(String, Uuid)>) {
        let varios = |campo: &str, ids: &[Uuid]| {
            ids.iter()
                .enumerate()
                .map(|(n, id)| (format!("regla.{campo}[{n}]"), *id))
                .collect::<Vec<_>>()
        };
        match self {
            Self::Volumen { producto_id, .. } => (
                Clase::Producto,
                vec![("regla.productoId".into(), *producto_id)],
            ),
            Self::Combo {
                producto_beneficiado_id,
                requiere_productos,
                ..
            } => {
                let mut r = varios("requiereProductos", requiere_productos);
                r.push((
                    "regla.productoBeneficiadoId".into(),
                    *producto_beneficiado_id,
                ));
                (Clase::Producto, r)
            }
            Self::Categoria { categoria_ids } => {
                (Clase::Categoria, varios("categoriaIds", categoria_ids))
            }
            Self::Marca { marca_ids } => (Clase::Marca, varios("marcaIds", marca_ids)),
            Self::Producto { producto_ids } => {
                (Clase::Producto, varios("productoIds", producto_ids))
            }
        }
    }

    /// Pide a Catálogo los productos que aún no llegaron por eventos y los
    /// guarda en la réplica, sin transacción abierta durante la llamada.
    pub(super) async fn traer_productos(
        &self,
        pool: &PgPool,
        catalogo: &Remotos,
        a: &Autor,
    ) -> Result<(), Error> {
        let (Clase::Producto, refs) = self.referencias() else {
            return Ok(());
        };
        let ids: BTreeSet<Uuid> = refs.into_iter().map(|(_, id)| id).collect();
        let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
        let faltan: Vec<Uuid> = sqlx::query_scalar(
            "SELECT e FROM unnest($1::uuid[]) AS e WHERE NOT EXISTS (SELECT 1 FROM r_productos p WHERE p.id = e)",
        )
        .bind(ids.into_iter().collect::<Vec<_>>())
        .fetch_all(&mut *tx)
        .await?;
        tx.revertir().await?;
        if faltan.is_empty() {
            return Ok(());
        }
        let productos = catalogo
            .productos(a.tenant, &faltan)
            .await
            .map_err(Error::Catalogo)?;
        let mut tx = TxTenant::iniciar(pool, a.tenant).await?;
        replicas::guardar_productos(&mut tx, productos).await?;
        tx.confirmar().await?;
        Ok(())
    }

    /// Lo mencionado debe existir y estar activo; lo que ya estaba en la regla
    /// `previa` se conserva aunque ya no lo esté.
    pub(super) async fn validar_referencias(
        &self,
        tx: &mut TxTenant,
        previa: Option<&Self>,
        c: &mut Campos,
    ) -> Result<(), Error> {
        let (clase, refs) = self.referencias();
        let previos: Vec<Uuid> = previa
            .map(Self::referencias)
            .filter(|(k, _)| *k == clase)
            .map(|(_, r)| r.into_iter().map(|(_, id)| id).collect())
            .unwrap_or_default();
        let ids: Vec<Uuid> = refs.iter().map(|(_, id)| *id).collect();
        let consulta = match clase {
            Clase::Producto => {
                sqlx::query_scalar("SELECT id FROM r_productos WHERE activo AND id = ANY($1)")
            }
            Clase::Categoria | Clase::Marca => sqlx::query_scalar(
                "SELECT id FROM r_referencias WHERE activo AND id = ANY($1) AND tipo = $2",
            ),
        }
        .bind(&ids);
        let consulta = match clase {
            Clase::Producto => consulta,
            Clase::Categoria => consulta.bind("CATEGORIA"),
            Clase::Marca => consulta.bind("MARCA"),
        };
        let activos: Vec<Uuid> = consulta.fetch_all(&mut **tx).await?;
        for (campo, id) in refs {
            if !activos.contains(&id) && !previos.contains(&id) {
                c.agregar(campo, format!("{id}: no existe o está inactivo."));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    const A: &str = "01938f00-0000-7000-8000-0000000d0001";
    const B: &str = "01938f00-0000-7000-8000-0000000d0002";

    fn errores(tipo: &str, regla: &Value) -> String {
        let mut c = Campos::default();
        let r = Regla::leer(tipo, regla, &mut c).unwrap();
        let e = c.terminar().err().map(|e| e.to_string());
        assert_eq!(r.is_none(), e.is_some(), "{tipo} {regla}");
        e.unwrap_or_default()
    }

    #[test]
    fn forma_segun_el_tipo() {
        for (tipo, regla) in [
            (
                "VOLUMEN",
                json!({"productoId": A, "cantidadMinimaBase": "0.5"}),
            ),
            (
                "COMBO",
                json!({"productoBeneficiadoId": A, "requiereProductos": [B], "requiereTodos": false}),
            ),
            ("CATEGORIA", json!({"categoriaIds": [A, B]})),
            ("MARCA", json!({"marcaIds": [A]})),
            ("PRODUCTO", json!({"productoIds": [A]})),
        ] {
            assert_eq!(errores(tipo, &regla), "");
        }
        for (tipo, regla, espera) in [
            ("3X2", json!({}), r#""tipo""#),
            (
                "VOLUMEN",
                json!({"productoId": A}),
                r#""regla.cantidadMinimaBase": ["Es obl"#,
            ),
            (
                "VOLUMEN",
                json!({"productoId": A, "cantidadMinimaBase": "0"}),
                r#""regla.cantidadMinimaBase": ["Valor inv"#,
            ),
            (
                "VOLUMEN",
                json!({"productoId": A, "cantidadMinimaBase": 10}),
                r#""regla.cantidadMinimaBase": ["Valor inv"#,
            ),
            (
                "PRODUCTO",
                json!({"productoIds": [A, "x"]}),
                r#""regla.productoIds[1]": ["Valor inv"#,
            ),
            (
                "PRODUCTO",
                json!({"productoIds": [A, A]}),
                r#""regla.productoIds": ["Hay ids"#,
            ),
            (
                "MARCA",
                json!({"marcaIds": []}),
                r#""regla.marcaIds": ["Elija"#,
            ),
            // La regla de otro tipo: sobra un campo y falta otro.
            (
                "MARCA",
                json!({"categoriaIds": [A]}),
                r#""regla.categoriaIds": ["Campo no"#,
            ),
            (
                "MARCA",
                json!({"categoriaIds": [A]}),
                r#""regla.marcaIds": ["Es obl"#,
            ),
            (
                "COMBO",
                json!({"productoBeneficiadoId": A, "requiereProductos": [B, A], "requiereTodos": true}),
                r#""regla.requiereProductos": ["El producto"#,
            ),
        ] {
            let e = errores(tipo, &regla);
            assert!(e.contains(espera), "{tipo} {regla}: {e}");
        }
    }

    #[test]
    fn limite_de_ids() {
        let regla = |n| {
            let ids: Vec<Uuid> = (0..n).map(|_| Uuid::now_v7()).collect();
            json!({"productoIds": ids})
        };
        assert_eq!(errores("PRODUCTO", &regla(MAX_IDS)), "");
        let e = errores("PRODUCTO", &regla(MAX_IDS + 1));
        assert!(e.contains(r#""regla.productoIds": ["Hasta 1000"#), "{e}");
    }

    #[test]
    fn forma_canonica() {
        let mut c = Campos::default();
        let v = json!({"productoId": A.to_uppercase(), "cantidadMinimaBase": "10.50"});
        let r = Regla::leer("VOLUMEN", &v, &mut c).unwrap().unwrap();
        assert_eq!(
            r.contenido().unwrap(),
            json!({"productoId": A, "cantidadMinimaBase": "10.5"})
        );
    }
}
