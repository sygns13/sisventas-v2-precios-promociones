//! Código generado de `contratos/proto` por `build.rs`.
#![allow(missing_docs, clippy::all)]

/// `sv.precios.v1`: servidor propio.
pub mod precios {
    tonic::include_proto!("sv.precios.v1");
}

/// `sv.catalogo.v1`: cliente.
pub mod catalogo {
    tonic::include_proto!("sv.catalogo.v1");
}

/// `sv.organizacion.v1`: cliente.
pub mod organizacion {
    tonic::include_proto!("sv.organizacion.v1");
}
