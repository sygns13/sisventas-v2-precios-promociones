//! Configuración desde variables de entorno (12-factor). Junta todas las
//! variables que faltan o son inválidas en un solo error, sin mostrar valores.

use std::{str::FromStr, time::Duration};

/// Variables obligatorias sin valor e inválidas de una carga.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("config: faltan variables: [{}]; inválidas: [{}]", faltan.join(", "), invalidas.join(", "))]
pub struct ErrorConfig {
    /// Obligatorias sin valor.
    pub faltan: Vec<String>,
    /// Con un valor que no se puede leer.
    pub invalidas: Vec<String>,
}

type Buscar<'a> = Box<dyn Fn(&str) -> Option<String> + 'a>;

/// Lector de variables `<PREFIJO>_<NOMBRE>`. Una variable vacía cuenta como ausente.
///
/// ```
/// # use sv_plataforma::config::Entorno;
/// let mut e = Entorno::con_busqueda("SV", |v| (v == "SV_DB_URL").then(|| "postgres://x".into()));
/// let url = e.requerida("DB_URL");
/// let puerto: u16 = e.leer("PUERTO", 8080);
/// e.terminar()?;
/// # assert_eq!((url.as_str(), puerto), ("postgres://x", 8080));
/// # Ok::<(), sv_plataforma::config::ErrorConfig>(())
/// ```
pub struct Entorno<'a> {
    prefijo: String,
    buscar: Buscar<'a>,
    faltan: Vec<String>,
    invalidas: Vec<String>,
}

impl<'a> Entorno<'a> {
    /// Lee del entorno del proceso.
    #[must_use]
    pub fn nuevo(prefijo: &str) -> Self {
        Self::con_busqueda(prefijo, |v| std::env::var(v).ok())
    }

    /// Lee con una función de búsqueda (pruebas).
    pub fn con_busqueda(prefijo: &str, buscar: impl Fn(&str) -> Option<String> + 'a) -> Self {
        Self {
            prefijo: prefijo.to_owned(),
            buscar: Box::new(buscar),
            faltan: Vec::new(),
            invalidas: Vec::new(),
        }
    }

    fn variable(&self, nombre: &str) -> String {
        if self.prefijo.is_empty() {
            nombre.to_owned()
        } else {
            format!("{}_{nombre}", self.prefijo)
        }
    }

    /// Valor opcional.
    #[must_use]
    pub fn opcional(&self, nombre: &str) -> Option<String> {
        (self.buscar)(&self.variable(nombre)).filter(|v| !v.is_empty())
    }

    /// Valor obligatorio. Si falta devuelve vacío y [`Self::terminar`] falla.
    pub fn requerida(&mut self, nombre: &str) -> String {
        self.opcional(nombre).unwrap_or_else(|| {
            self.faltan.push(self.variable(nombre));
            String::new()
        })
    }

    /// Texto con valor por defecto.
    #[must_use]
    pub fn texto(&self, nombre: &str, defecto: &str) -> String {
        self.opcional(nombre).unwrap_or_else(|| defecto.to_owned())
    }

    /// Valor de un tipo que se lee con [`FromStr`], con valor por defecto.
    pub fn leer<T: FromStr>(&mut self, nombre: &str, defecto: T) -> T {
        self.con(nombre, defecto, |v| v.parse().ok())
    }

    /// Duración con el formato de Go en enteros: `30s`, `15m`, `1h30m`, `500ms`.
    pub fn duracion(&mut self, nombre: &str, defecto: Duration) -> Duration {
        self.con(nombre, defecto, leer_duracion)
    }

    /// Lista separada por comas, sin elementos vacíos.
    #[must_use]
    pub fn lista(&self, nombre: &str, defecto: &[&str]) -> Vec<String> {
        match self.opcional(nombre) {
            Some(v) => v
                .split(',')
                .map(str::trim)
                .filter(|x| !x.is_empty())
                .map(str::to_owned)
                .collect(),
            None => defecto.iter().map(|&x| x.to_owned()).collect(),
        }
    }

    fn con<T>(&mut self, nombre: &str, defecto: T, leer: impl Fn(&str) -> Option<T>) -> T {
        let Some(valor) = self.opcional(nombre) else {
            return defecto;
        };
        leer(&valor).unwrap_or_else(|| {
            self.invalidas.push(self.variable(nombre));
            defecto
        })
    }

    /// Falla si faltó alguna variable obligatoria o alguna es inválida.
    ///
    /// # Errors
    /// [`ErrorConfig`] con todas las variables que faltan o son inválidas.
    pub fn terminar(mut self) -> Result<(), ErrorConfig> {
        if self.faltan.is_empty() && self.invalidas.is_empty() {
            return Ok(());
        }
        self.faltan.sort();
        self.invalidas.sort();
        Err(ErrorConfig {
            faltan: self.faltan,
            invalidas: self.invalidas,
        })
    }
}

fn leer_duracion(texto: &str) -> Option<Duration> {
    let mut resto = texto;
    let mut total = Duration::ZERO;
    while !resto.is_empty() {
        let fin = resto.find(|c: char| !c.is_ascii_digit())?;
        let (numero, cola) = resto.split_at(fin);
        let fin = cola
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(cola.len());
        let (unidad, cola) = cola.split_at(fin);
        let n: u64 = numero.parse().ok()?;
        let tramo = match unidad {
            "ms" => Duration::from_millis(n),
            "s" => Duration::from_secs(n),
            "m" => Duration::from_secs(n.checked_mul(60)?),
            "h" => Duration::from_secs(n.checked_mul(3600)?),
            _ => return None,
        };
        total = total.checked_add(tramo)?;
        resto = cola;
    }
    (!texto.is_empty()).then_some(total)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    #[test]
    fn junta_faltantes_e_invalidas_sin_valores() {
        let mut e = Entorno::con_busqueda("SV", |v| match v {
            "SV_PUERTO" => Some("secreto".into()),
            "SV_ESPERA" => Some("5x".into()),
            "SV_VACIA" => Some(String::new()),
            _ => None,
        });
        assert_eq!(e.requerida("VACIA"), "");
        e.requerida("DB_URL");
        assert_eq!(e.leer("PUERTO", 1_u16), 1);
        e.duracion("ESPERA", Duration::ZERO);
        let error = e.terminar().unwrap_err();
        assert_eq!(error.faltan, ["SV_DB_URL", "SV_VACIA"]);
        assert_eq!(error.invalidas, ["SV_ESPERA", "SV_PUERTO"]);
        assert!(!error.to_string().contains("secreto"));
    }

    #[test]
    fn listas_y_prefijo_vacio() {
        let e = Entorno::con_busqueda("", |v| (v == "ALGS").then(|| "RS256, ,ES256".into()));
        assert_eq!(e.lista("ALGS", &[]), ["RS256", "ES256"]);
        assert_eq!(e.lista("OTRA", &["x"]), ["x"]);
        assert_eq!(e.texto("OTRA", "y"), "y");
    }

    #[test]
    fn duraciones() {
        for (texto, espera) in [
            ("30s", Some(30_000)),
            ("15m", Some(900_000)),
            ("1h30m", Some(5_400_000)),
            ("500ms", Some(500)),
            ("", None),
            ("5", None),
            ("s", None),
            ("-5s", None),
            ("1.5s", None),
            ("99999999999999999999s", None),
        ] {
            assert_eq!(
                leer_duracion(texto),
                espera.map(Duration::from_millis),
                "{texto}"
            );
        }
    }
}
