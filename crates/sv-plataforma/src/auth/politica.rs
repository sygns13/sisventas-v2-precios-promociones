//! Permisos por rol y por cuenta de servicio.

use std::collections::BTreeMap;

use serde::Deserialize;

use super::PREFIJO_SERVICIO;

type Mapa = BTreeMap<String, Vec<String>>;

/// Mapa rol → permisos y cuenta de servicio (`azp`) → permisos (R121). Mismo
/// YAML que los servicios Go, embebido con `include_str!`:
///
/// ```yaml
/// roles:
///   empresa-owner: [precios:leer, precios:editar]
/// servicios:
///   svc-ventas: [precios:leer]
/// ```
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Politica {
    roles: Mapa,
    servicios: Mapa,
}

/// Política mal formada.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("auth: política: {0}")]
pub struct ErrorPolitica(String);

impl Politica {
    /// Lee una política YAML.
    ///
    /// # Errors
    /// Claves desconocidas, nombres o permisos mal formados, o cuentas de
    /// servicio sin el prefijo `svc-`.
    pub fn de_yaml(yaml: &str) -> Result<Self, ErrorPolitica> {
        let p: Self = serde_norway::from_str(yaml).map_err(|e| ErrorPolitica(e.to_string()))?;
        let mut faltas = Vec::new();
        for (nombre, permisos) in p.roles.iter().chain(&p.servicios) {
            if !es_nombre(nombre) {
                faltas.push(format!("nombre {nombre:?} mal formado"));
            }
            for x in permisos {
                if !x
                    .split_once(':')
                    .is_some_and(|(recurso, accion)| es_nombre(recurso) && es_nombre(accion))
                {
                    faltas.push(format!(
                        "{nombre}: permiso {x:?} mal formado (recurso:accion)"
                    ));
                }
            }
        }
        for nombre in p.servicios.keys() {
            if !nombre.starts_with(PREFIJO_SERVICIO) {
                faltas.push(format!(
                    "servicio {nombre:?} sin el prefijo {PREFIJO_SERVICIO}"
                ));
            }
        }
        if faltas.is_empty() {
            Ok(p)
        } else {
            Err(ErrorPolitica(faltas.join("; ")))
        }
    }

    pub(super) fn de_roles(&self, roles: &[String]) -> Vec<String> {
        ordenar(roles.iter().filter_map(|r| self.roles.get(r)).flatten())
    }

    pub(super) fn de_servicio(&self, azp: &str) -> Vec<String> {
        ordenar(self.servicios.get(azp).into_iter().flatten())
    }
}

fn ordenar<'a>(permisos: impl Iterator<Item = &'a String>) -> Vec<String> {
    let mut v: Vec<String> = permisos.cloned().collect();
    v.sort();
    v.dedup();
    v
}

/// `[a-z][a-z0-9-]*`
fn es_nombre(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    #[test]
    fn une_permisos_de_los_roles() {
        let p = Politica::de_yaml(
            "roles:\n  a: [x:leer, x:editar]\n  b: [x:leer]\nservicios:\n  svc-v: [y:leer]\n",
        )
        .unwrap();
        let roles = ["b", "a", "otro"].map(str::to_owned);
        assert_eq!(p.de_roles(&roles), ["x:editar", "x:leer"]);
        assert_eq!(p.de_servicio("svc-v"), ["y:leer"]);
        assert!(p.de_servicio("a").is_empty());
    }

    #[test]
    fn rechaza_politicas_mal_formadas() {
        for y in [
            "rols: {}",
            "roles: {A: [x:leer]}",
            "roles: {a: [leer]}",
            "roles: {a: ['x:leer:y']}",
            "servicios: {ventas: [x:leer]}",
            "roles: 5",
        ] {
            assert!(Politica::de_yaml(y).is_err(), "{y}");
        }
    }
}
