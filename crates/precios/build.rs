//! Compila `contratos/proto` con `protox`: no hace falta `protoc`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const RAIZ: &str = "../../contratos/proto";
    let protos = ["precios", "catalogo", "organizacion"].map(|s| format!("sv/{s}/v1/{s}.proto"));
    println!("cargo:rerun-if-changed={RAIZ}");
    // sqlx::migrate! no detecta los archivos nuevos.
    println!("cargo:rerun-if-changed=../../migrations");
    tonic_prost_build::configure().compile_fds(protox::compile(protos, [RAIZ])?)?;
    Ok(())
}
