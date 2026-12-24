//! Tareas de desarrollo: `cargo run -p xtask -- contratos <sync|verificar>`.
//!
//! Mantiene copias versionadas de otros repos, cada una con su manifiesto
//! SHA-256 (R427) en el formato de los servicios Go: `<sha256>  <ruta
//! relativa>`, ordenado.
//!
//! - `contratos/fixtures/`: casos dorados de cálculo y vectores de tokens;
//! - `contratos/eventos/`: JSON Schema y ejemplos de los eventos que se prueban;
//! - `contratos/esquemas/`: reglas de promoción por tipo;
//! - `contratos/proto/`: gRPC propio y de los servicios que se llaman (los
//!   compila `crates/precios/build.rs`);
//! - `contratos/graphql/`: SDL del subgrafo;
//! - `contratos/catalogos/`: montos del ICBPER (R436);
//! - `crates/sv-plataforma/migraciones/`: DDL común de `libs-go/datos`, solo el
//!   bloque `Up` de goose, que es lo que aplica `sqlx`.

use std::{
    collections::BTreeMap,
    error::Error,
    fmt::Write as _,
    fs, io,
    path::{Path, PathBuf},
    process::ExitCode,
};

use sha2::{Digest, Sha256};

type Archivos = BTreeMap<String, Vec<u8>>;
type Resultado<T> = Result<T, Box<dyn Error>>;

const MANIFIESTO: &str = "MANIFIESTO.sha256";

/// Una copia: archivos que terminan en `sufijo` de `directorios` (relativos a `origen`).
struct Copia {
    origen: &'static str,
    destino: &'static str,
    directorios: &'static [&'static str],
    sufijo: &'static str,
    transformar: fn(&str) -> Resultado<String>,
}

const COPIAS: [Copia; 7] = [
    Copia {
        origen: "../contratos/fixtures",
        destino: "contratos/fixtures",
        directorios: &["auth", "calculo", "esquemas"],
        sufijo: ".json",
        transformar: igual,
    },
    Copia {
        origen: "../contratos/eventos",
        destino: "contratos/eventos",
        directorios: &[
            "_comun",
            "_tipos",
            "ping",
            "ping/ejemplos",
            "precios",
            "precios/ejemplos",
            "catalogo",
            "catalogo/ejemplos",
            "organizacion",
            "organizacion/ejemplos",
        ],
        sufijo: ".json",
        transformar: igual,
    },
    Copia {
        origen: "../contratos/esquemas",
        destino: "contratos/esquemas",
        directorios: &["promociones"],
        sufijo: ".json",
        transformar: igual,
    },
    Copia {
        origen: "../contratos/proto",
        destino: "contratos/proto",
        directorios: &["sv/precios/v1", "sv/catalogo/v1", "sv/organizacion/v1"],
        sufijo: ".proto",
        transformar: igual,
    },
    Copia {
        origen: "../contratos/graphql",
        destino: "contratos/graphql",
        directorios: &["."],
        sufijo: "precios.graphql",
        transformar: igual,
    },
    Copia {
        origen: "../contratos/catalogos",
        destino: "contratos/catalogos",
        directorios: &["icbper"],
        sufijo: ".csv",
        transformar: igual,
    },
    Copia {
        origen: "../libs-go/datos/migraciones",
        destino: "crates/sv-plataforma/migraciones",
        directorios: &["."],
        sufijo: ".sql",
        transformar: solo_up,
    },
];

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let accion = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["contratos", "sync"] => sync,
        ["contratos", "verificar"] => verificar,
        _ => {
            eprintln!("uso: cargo run -p xtask -- contratos <sync|verificar>");
            return ExitCode::FAILURE;
        }
    };
    for c in &COPIAS {
        match accion(&raiz(), c) {
            Ok(msg) => println!("{}: {msg}", c.destino),
            Err(e) => {
                eprintln!("error: {}: {e}", c.destino);
                return ExitCode::FAILURE;
            }
        }
    }
    ExitCode::SUCCESS
}

fn raiz() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[allow(clippy::unnecessary_wraps)] // firma de Copia::transformar
fn igual(texto: &str) -> Resultado<String> {
    Ok(texto.to_owned())
}

/// Bloque `Up` de una migración goose, sin sus anotaciones.
fn solo_up(texto: &str) -> Resultado<String> {
    let (cabecera, resto) = texto
        .split_once("-- +goose Up\n")
        .ok_or("migración sin «-- +goose Up»")?;
    let up = resto
        .split_once("-- +goose Down")
        .map_or(resto, |(up, _)| up);
    let mut salida = String::new();
    for linea in cabecera.lines().chain(up.trim().lines()) {
        if !linea.starts_with("-- +goose Statement") {
            salida.push_str(linea);
            salida.push('\n');
        }
    }
    if salida.contains("+goose") {
        return Err("anotación de goose no soportada".into());
    }
    Ok(salida)
}

/// Archivos de la copia bajo `base`, con fin de línea LF.
fn leer(base: &Path, c: &Copia) -> Resultado<Archivos> {
    let mut archivos = Archivos::new();
    for dir in c.directorios {
        let entradas = match fs::read_dir(base.join(dir)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            otro => otro?,
        };
        for entrada in entradas {
            let ruta = entrada?.path();
            if let Some(nombre) = ruta.file_name().and_then(|n| n.to_str())
                && nombre.ends_with(c.sufijo)
            {
                let clave = if *dir == "." {
                    nombre.to_owned()
                } else {
                    format!("{dir}/{nombre}")
                };
                archivos.insert(clave, fs::read_to_string(&ruta)?.replace('\r', "").into());
            }
        }
    }
    Ok(archivos)
}

/// Archivos del repo de origen, ya transformados.
fn leer_origen(raiz: &Path, c: &Copia) -> Resultado<Archivos> {
    let mut archivos = leer(&raiz.join(c.origen), c)?;
    for (ruta, bytes) in &mut archivos {
        let texto = std::str::from_utf8(bytes)?;
        let nuevo = (c.transformar)(texto).map_err(|e| format!("{ruta}: {e}"))?;
        *bytes = nuevo.into();
    }
    Ok(archivos)
}

fn manifiesto(archivos: &Archivos) -> String {
    let mut s = String::new();
    for (ruta, bytes) in archivos {
        for b in Sha256::digest(bytes) {
            let _ = write!(s, "{b:02x}");
        }
        let _ = writeln!(s, "  {ruta}");
    }
    s
}

fn sync(raiz: &Path, c: &Copia) -> Resultado<String> {
    let nuevos = leer_origen(raiz, c)?;
    if nuevos.is_empty() {
        return Err(format!("{} no está o está vacío", c.origen).into());
    }
    let copia = raiz.join(c.destino);
    for ruta in leer(&copia, c)?.keys().filter(|r| !nuevos.contains_key(*r)) {
        fs::remove_file(copia.join(ruta))?;
    }
    for (ruta, bytes) in &nuevos {
        let destino = copia.join(ruta);
        if let Some(dir) = destino.parent() {
            fs::create_dir_all(dir)?;
        }
        fs::write(destino, bytes)?;
    }
    fs::write(copia.join(MANIFIESTO), manifiesto(&nuevos))?;
    Ok(format!("{} archivos copiados", nuevos.len()))
}

/// La copia coincide con su manifiesto y, si está el repo de origen, con él.
fn verificar(raiz: &Path, c: &Copia) -> Resultado<String> {
    let copia = raiz.join(c.destino);
    let actuales = leer(&copia, c)?;
    let registrado = fs::read_to_string(copia.join(MANIFIESTO))?.replace('\r', "");
    if manifiesto(&actuales) != registrado {
        return Err("la copia no coincide con su manifiesto: task contratos:sync".into());
    }
    if !raiz.join(c.origen).is_dir() {
        return Ok(format!(
            "{} archivos al día con el manifiesto (sin {})",
            actuales.len(),
            c.origen
        ));
    }
    if leer_origen(raiz, c)? != actuales {
        return Err(format!("la copia difiere de {}: task contratos:sync", c.origen).into());
    }
    Ok(format!(
        "{} archivos al día con {}",
        actuales.len(),
        c.origen
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    /// En la CI no están los otros repos: solo se compara con el manifiesto.
    #[test]
    fn las_copias_del_repo_estan_al_dia() {
        for c in &COPIAS {
            verificar(&raiz(), c).unwrap();
        }
    }

    #[test]
    fn sync_copia_borra_sobrantes_y_verificar_detecta_cambios() {
        let base = std::env::temp_dir().join(format!("xtask-{}", std::process::id()));
        let c = Copia {
            origen: "origen",
            destino: "copia",
            directorios: &["calculo"],
            sufijo: ".json",
            transformar: igual,
        };
        for dir in ["origen/calculo", "copia/calculo"] {
            fs::create_dir_all(base.join(dir)).unwrap();
        }
        fs::write(base.join("origen/calculo/a.json"), "{}\r\n").unwrap();
        fs::write(base.join("copia/calculo/viejo.json"), "{}").unwrap();

        sync(&base, &c).unwrap();
        assert!(!base.join("copia/calculo/viejo.json").exists());
        assert_eq!(
            fs::read(base.join("copia/calculo/a.json")).unwrap(),
            b"{}\n"
        );
        assert!(verificar(&base, &c).is_ok());

        fs::write(base.join("origen/calculo/a.json"), "[]").unwrap();
        assert!(verificar(&base, &c).is_err(), "difiere del origen");
        fs::remove_dir_all(base.join("origen")).unwrap();
        assert!(
            verificar(&base, &c).is_ok(),
            "sin el origen, basta el manifiesto"
        );
        assert!(sync(&base, &c).is_err(), "sin origen no se borra la copia");
        fs::write(base.join("copia/calculo/a.json"), "[]").unwrap();
        assert!(verificar(&base, &c).is_err(), "difiere del manifiesto");
        fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn solo_up_quita_goose_y_el_down() {
        let sql = "-- Título.\n\n-- +goose Up\n-- +goose StatementBegin\nSELECT 1;\n-- +goose StatementEnd\n\n-- +goose Down\nDROP TABLE x;\n";
        assert_eq!(solo_up(sql).unwrap(), "-- Título.\n\nSELECT 1;\n");
        assert!(solo_up("SELECT 1;").is_err());
        assert!(solo_up("-- +goose Up\n-- +goose NO TRANSACTION\nSELECT 1;").is_err());
    }
}
