//! Tareas de desarrollo: `cargo run -p xtask -- contratos <sync|verificar>`.
//!
//! Mantiene en `contratos/fixtures/` la copia versionada de los casos dorados
//! de `../contratos/fixtures` con su manifiesto SHA-256 (R427), en el mismo
//! formato que los servicios Go: `<sha256>  <ruta relativa>`, ordenado.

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

const MANIFIESTO: &str = "MANIFIESTO.sha256";
const DIRECTORIOS: [&str; 2] = ["calculo", "esquemas"];

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let raiz = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let copia = raiz.join("contratos/fixtures");
    let origen = raiz.join("../contratos/fixtures");
    let r = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["contratos", "sync"] => sync(&origen, &copia),
        ["contratos", "verificar"] => verificar(&origen, &copia),
        _ => Err("uso: cargo run -p xtask -- contratos <sync|verificar>".into()),
    };
    match r {
        Ok(msg) => {
            println!("{msg}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// JSON de los directorios de contratos, con fin de línea LF.
fn leer(raiz: &Path) -> io::Result<Archivos> {
    let mut archivos = Archivos::new();
    for dir in DIRECTORIOS {
        for entrada in fs::read_dir(raiz.join(dir))? {
            let ruta: PathBuf = entrada?.path();
            if ruta.extension().is_some_and(|x| x == "json")
                && let Some(nombre) = ruta.file_name().and_then(|n| n.to_str())
            {
                let mut bytes = fs::read(&ruta)?;
                bytes.retain(|b| *b != b'\r');
                archivos.insert(format!("{dir}/{nombre}"), bytes);
            }
        }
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

fn sync(origen: &Path, copia: &Path) -> Result<String, Box<dyn Error>> {
    let nuevos = leer(origen).map_err(|e| format!("{}: {e}", origen.display()))?;
    for dir in DIRECTORIOS {
        fs::create_dir_all(copia.join(dir))?;
    }
    for ruta in leer(copia)?.keys().filter(|r| !nuevos.contains_key(*r)) {
        fs::remove_file(copia.join(ruta))?;
    }
    for (ruta, bytes) in &nuevos {
        fs::write(copia.join(ruta), bytes)?;
    }
    fs::write(copia.join(MANIFIESTO), manifiesto(&nuevos))?;
    Ok(format!("{} archivos copiados", nuevos.len()))
}

/// La copia coincide con su manifiesto y, si está el repo contratos, con él.
fn verificar(origen: &Path, copia: &Path) -> Result<String, Box<dyn Error>> {
    let actuales = leer(copia)?;
    let registrado = fs::read_to_string(copia.join(MANIFIESTO))?.replace('\r', "");
    if manifiesto(&actuales) != registrado {
        return Err("la copia no coincide con su manifiesto: task contratos:sync".into());
    }
    if !origen.is_dir() {
        return Ok(format!(
            "{} archivos al día con el manifiesto (sin el repo contratos)",
            actuales.len()
        ));
    }
    if leer(origen)? != actuales {
        return Err("la copia difiere de ../contratos: task contratos:sync".into());
    }
    Ok(format!("{} archivos al día con contratos", actuales.len()))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    /// En la CI no está el repo contratos: solo se compara con el manifiesto.
    #[test]
    fn la_copia_del_repo_esta_al_dia() {
        let raiz = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        verificar(
            &raiz.join("../contratos/fixtures"),
            &raiz.join("contratos/fixtures"),
        )
        .unwrap();
    }

    fn arbol(nombre: &str, json: &str) -> PathBuf {
        let raiz = std::env::temp_dir().join(format!("sv-xtask-{}-{nombre}", std::process::id()));
        let _ = fs::remove_dir_all(&raiz);
        for dir in DIRECTORIOS {
            fs::create_dir_all(raiz.join(dir)).unwrap();
        }
        fs::write(raiz.join("calculo/a.json"), json).unwrap();
        raiz
    }

    #[test]
    fn sync_y_verificar() {
        let origen = arbol("origen", "{\r\n}");
        let copia = arbol("copia", "viejo");
        fs::write(copia.join("calculo/sobra.json"), "{}").unwrap();
        fs::write(copia.join(MANIFIESTO), "").unwrap();
        assert!(verificar(&origen, &copia).is_err(), "manifiesto vacío");

        sync(&origen, &copia).unwrap();
        assert_eq!(fs::read(copia.join("calculo/a.json")).unwrap(), b"{\n}");
        assert!(!copia.join("calculo/sobra.json").exists());
        verificar(&origen, &copia).unwrap();
        verificar(Path::new("no-existe"), &copia).unwrap();

        fs::write(origen.join("calculo/a.json"), "{ }").unwrap();
        let e = verificar(&origen, &copia).unwrap_err().to_string();
        assert!(e.contains("difiere"), "{e}");
        fs::write(copia.join("calculo/a.json"), "{ }").unwrap();
        let e = verificar(&origen, &copia).unwrap_err().to_string();
        assert!(e.contains("manifiesto"), "{e}");

        for d in [origen, copia] {
            fs::remove_dir_all(d).unwrap();
        }
    }
}
