# syntax=docker/dockerfile:1
# Imagen de precios (06-precios-promociones T4): multi-stage → distroless con glibc, usuario no root.
# Las imágenes base se fijan en plataforma/versions.env (SV_IMG_RUST, SV_IMG_DISTROLESS_CC).
ARG SV_IMG_RUST
ARG SV_IMG_DISTROLESS_CC

FROM ${SV_IMG_RUST} AS build
# aws-lc-rs compila C
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# La imagen ya trae la versión de rust-toolchain.toml: sin los componentes de desarrollo.
RUN rm rust-toolchain.toml
# target es caché: el binario se copia fuera.
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target \
    cargo build --release --locked -p precios && cp target/release/precios /precios

FROM ${SV_IMG_DISTROLESS_CC}
COPY --from=build /precios /precios
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/precios"]
