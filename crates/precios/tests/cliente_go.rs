//! Levanta el gRPC con los casos dorados y corre contra él el cliente Go de
//! `cliente-go`, como lo harán Ventas y Compras: `task test:go`.
#![allow(clippy::unwrap_used, clippy::panic)]

mod comun;

use std::path::Path;

use comun::{app::app, casos};
use serde_json::{Value, json};
use sv_plataforma::testkit::TENANT_A;
use tokio::process::Command;

#[tokio::test]
#[ignore = "necesita Go: task test:go"]
async fn cliente_go() {
    let a = app().await;
    let url = a.grpc().await;
    let casos: Vec<Value> = casos::cargar(&a.pool)
        .await
        .iter()
        .map(|c| {
            json!({"nombre": c.nombre, "cotizar": c.cotizar, "impuestos": c.impuestos, "esperado": c.esperado,
                   "esperadoDeCompra": c.esperado_de_compra()})
        })
        .collect();
    let archivo = std::env::temp_dir().join(format!("sv-casos-{}.json", uuid::Uuid::now_v7()));
    std::fs::write(&archivo, json!(casos).to_string()).unwrap();
    let firmar = |c| a.idp.firmar(&c);
    let r = Command::new("go")
        .args(["test", "-count=1", "-v", "./..."])
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../cliente-go"))
        .env("SV_PRUEBA_GRPC", url.trim_start_matches("http://"))
        .env("SV_PRUEBA_CASOS", &archivo)
        .env("SV_PRUEBA_VENTAS", firmar(a.idp.servicio("svc-ventas")))
        .env("SV_PRUEBA_COMPRAS", firmar(a.idp.servicio("svc-compras")))
        .env(
            "SV_PRUEBA_USUARIO",
            firmar(a.idp.usuario(TENANT_A, &["empresa-owner"])),
        )
        .status()
        .await;
    std::fs::remove_file(&archivo).unwrap();
    assert!(r.unwrap().success());
}
