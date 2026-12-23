# CLAUDE.md — sisventas-v2/precios-promociones

Guía para Claude Code en este repo. Spec: [`../../.specs/06-precios-promociones/`](../../.specs/06-precios-promociones/) (requirements, design, tasks). Reglas generales y ADR: `../../.specs/README.md`, `../../.specs/adr/`.

## Qué es

Servicio Rust `precios` de la v2, dueño de listas de precios, promociones, política de descuento manual y el motor único de cálculo de importes e impuestos (ADR-013). No es dueño de productos (`04`), tasas (`03`), costos (`07`) ni documentos (`09`).

## Comandos

Requisitos: `rustup` (la versión la fija `rust-toolchain.toml`; en Windows, VS Build Tools con C++), `task`, `gitleaks`. Opcionales: `cargo install --locked cargo-llvm-cov cargo-audit` (versiones en `../plataforma/versions.env`).

- `task` — lint, pruebas y secretos. `task build`.
- `task test` — todo. **Una sola prueba:** `task test -- -p sv-calculo --test fixtures casos_dorados`.
- `task lint` — `rustfmt` y `clippy -D warnings`.
- `task cobertura` — `sv-calculo` ≥ 85 % (PRE-NF5). `task auditoria` — RustSec.
- `task bench` — `criterion`: el motor con 50 líneas y 5 promociones (≈ 34 µs el 2026-12-23). Medirlo sin otra carga en la PC.
- `task contratos:sync` — copia los casos dorados de `../contratos/fixtures` a `contratos/fixtures` con manifiesto; ejecutarla si cambian. `task contratos:verificar` — copia contra su manifiesto e igual a contratos (también corre en `task test`).
- CI (`.github/workflows/ci.yml`): `rust.yml` y `secrets.yml` de plataforma (`@v1`).

## Arquitectura

*Workspace* de Cargo. `sv-plataforma` (T3) y el servicio `precios` (T4) llegan después.

- `crates/sv-calculo` — motor puro, sin E/S (ADR-013; design §4). `calcular(&Contexto, &[Linea]) -> Result<Documento, Rechazo>`; `motor.rs` (precio → descuento → ISC → IGV → ICBPER → totales), `promociones.rs` (condición y alcance), `redondeo.rs` (HALF_UP y aritmética con control de desborde), `modelo.rs`.
  - Decimal siempre (`rust_decimal`); `float_arithmetic`, `unwrap`, `panic` e indexar son errores de clippy fuera de las pruebas.
  - Listas con impuesto: el total es el precio y los impuestos salen por diferencia (R418). El descuento se calcula en la base de la lista (R419) y se informa sin impuestos.
  - El servicio decide la lista, las promociones activas del establecimiento, los permisos y el tope; el motor solo calcula. Una línea con error rechaza el documento, con un código por línea.
  - Pruebas: `tests/fixtures.rs` (casos dorados, comparación exacta del JSON), `tests/propiedades.rs` (`proptest`, 10 000 casos por propiedad), `tests/limites.rs` (negativos y desborde).
  - **Cambiar un importe esperado es cambiar una regla de negocio:** primero la decisión en `preguntas.md`, luego el caso en `contratos`, `task contratos:sync` y al final el motor.
- `crates/xtask` — tareas de desarrollo (copia de contratos).

## Reglas de oro

- No modificar nada fuera de `sisventas-v2/`. El legado (`Angular-Frontend`, `Java-Backend`, `bd`) es solo lectura.
- Sin secretos en git: `.env`, certificados y llaves están en `.gitignore`; `gitleaks detect` debe salir limpio. No copiar secretos del legado.
- E/S no bloqueante, deadlines y cancelación (ADR-007). Multiempresa: tenant del token + RLS (ADR-005).
- Si una decisión no está en la spec o en una ADR aceptada: detenerse y preguntar.
- Rama principal `master`. Una tarea de `tasks.md` = una rama `tarea/<spec>-<Tn>` = un PR. Commits convencionales. Sin merge sin revisión del usuario.
- Al terminar una tarea: marcar la casilla en `.specs/<spec>/tasks.md`, actualizar `trazabilidad.md`/`preguntas.md` si corresponde y este archivo si cambian comandos o convenciones.
