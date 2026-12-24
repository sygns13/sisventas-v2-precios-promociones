# CLAUDE.md — sisventas-v2/precios-promociones

Guía para Claude Code en este repo. Spec: [`../../.specs/06-precios-promociones/`](../../.specs/06-precios-promociones/) (requirements, design, tasks). Reglas generales y ADR: `../../.specs/README.md`, `../../.specs/adr/`.

## Qué es

Servicio Rust `precios` de la v2, dueño de listas de precios, promociones, política de descuento manual y el motor único de cálculo de importes e impuestos (ADR-013). No es dueño de productos (`04`), tasas (`03`), costos (`07`) ni documentos (`09`).

## Comandos

Requisitos: `rustup` (la versión la fija `rust-toolchain.toml`; en Windows, VS Build Tools con C++), `task`, `gitleaks`, Docker (pruebas de `sv-plataforma` con Testcontainers). Opcionales: `cargo install --locked cargo-llvm-cov cargo-audit` (versiones en `../plataforma/versions.env`).

- `task` — lint, pruebas y secretos. `task build`.
- `task test` — todo. **Una sola prueba:** `task test -- -p sv-calculo --test fixtures casos_dorados`.
- `task lint` — `rustfmt` y `clippy -D warnings`.
- `task cobertura` — workspace ≥ 85 %, como la CI (PRE-NF5). `task auditoria` — RustSec.
- `task bench` — `criterion`: el motor con 50 líneas y 5 promociones (≈ 34 µs el 2026-12-23). Medirlo sin otra carga en la PC.
- `task up` — construye y levanta el servicio en el compose (todo junto: `task up:precios` en `../plataforma`). `task replicas -- -tenant <uuid>...` — carga inicial de las réplicas. `task logs`.
- `task contratos:sync` — copia, con manifiesto, lo que se usa de `../contratos` (`fixtures`, `eventos`, `esquemas`, `proto`, `graphql`, `catalogos/icbper`) a `contratos/` y el DDL común de `../libs-go/datos/migraciones` (solo el bloque `Up` de goose) a `crates/sv-plataforma/migraciones`; ejecutarla si cambian. Lo que se copia está en `COPIAS` (`crates/xtask`). `task contratos:verificar` — copias contra su manifiesto e iguales al origen (también corre en `task test`).
- CI (`.github/workflows/ci.yml`): `rust.yml` y `secrets.yml` de plataforma (`@v1`).

## Arquitectura

*Workspace* de Cargo.

- `crates/precios` — el servicio: `axum` (`/health/*`, REST bajo `/api/precios`, `POST /graphql`), `tonic`, relay, dos consumidores, job de vigencias y avisos de la caché; `servicio.rs` arma todo y lo apaga en orden.
  - Comandos: sin argumentos sirve; `salud` (healthcheck); `replicas -tenant <uuid>...` (pide *snapshots* con la cuenta `svc-precios`, que no puede pedir los de todos).
  - `migrations/` (raíz, `sqlx`): toda tabla con `tenant_id` lleva `plataforma.habilitar_rls` y va en la lista `TABLAS` de `tests/esquema.rs`; las FK son compuestas con `tenant_id`. `montos_icbper` es nacional y de solo lectura: un monto nuevo se agrega al catálogo de `contratos` y en una migración nueva.
  - `listas/`: H-PRE-01. Los cambios de cabecera de una empresa van uno tras otro (candado en `cambiar`): así se cumplen PRE-R1 y una sola lista activa por establecimiento y fecha (R456). Los ítems bloquean la lista en modo compartido.
    - `resolver` (interno; lo usarán T7 y T8): una consulta por lote; orden en R455. El precio final lo da `PrecioLista::precio(factor)` de `sv-calculo`.
    - Quitar un ítem deja `valor = NULL` (R459): toda consulta de `items_lista` filtra `valor IS NOT NULL`, salvo el *snapshot*.
    - Un producto o unidad que falta en la réplica se pide a Catálogo (`Remotos::productos`, sin transacción abierta) y se guarda con la misma regla de versión.
  - `promociones/`: H-PRE-02. `publicada` es lo último que se anunció; el job (`vigencia.rs`, cada minuto, una instancia por empresa) y cada comando lo comparan con el estado, suben la versión y encolan el evento en la misma transacción.
    - El estado sale del `Reloj`: en producción, la hora de PostgreSQL (R476); en las pruebas, `Reloj::Fijo`. `vigente_hasta` es exclusive. La condición está en la función SQL `promocion_activa` y en `Estado::en`: cambiarlas juntas.
    - `regla.rs`: la forma la valida el JSON Schema de `contratos/esquemas/promociones` (incluido en el binario); las referencias, la réplica.
  - `descuentos.rs`: topes por rol (PRE-R6). Sin filas rigen los iniciales; guardar escribe los seis roles. `Topes::para` da el más permisivo de los roles que venden (R474).
  - `condiciones.rs`: `CacheCondiciones::consultar` da el `Contexto` del motor (lo usarán T7 y T8). Una tabla nueva que entre en la caché necesita el *trigger* `avisar` (migración `00005`).
  - `http.rs`: cada ruta declara su permiso; las altas llevan `idempotencia`. `error.rs`: errores RFC 9457; los 422 dan `errors[campo]`.
  - `replicas/`: `precios-catalogo` y `precios-organizacion`. Cada fila guarda la versión de su entidad y solo la reemplaza una mayor, venga de evento o de *snapshot*. Un evento que no cumple el contrato va a la DLQ sin reintentos.
  - `politica.yaml`: permisos por rol y por cuenta de servicio. El gRPC solo acepta cuentas de servicio y exige `tenant_id`; en GraphQL cada consulta exige `precios:leer`.
  - `proto.rs`: lo genera `build.rs` desde `contratos/proto` con `protox` (sin `protoc`).
  - Pendiente: `Cotizar` y `CalcularImpuestos` (T7; hoy `UNIMPLEMENTED`), el resto del subgrafo (T8).
  - Pruebas: `listas` (H-PRE-01 por HTTP, dos empresas, concurrencia, eventos contra su esquema, *snapshot*; Catálogo falso en `comun/catalogo.rs`; servicio HTTP en `comun/app.rs`), `promociones` (H-PRE-02 y H-PRE-04: HTTP, reloj simulado, varios jobs a la vez, caché, importes del diseño), `replicas` (desorden, repetidos, *snapshot* viejo, JetStream), `esquema` (RLS, privilegios, ICBPER), `api` (servicio completo, seguridad, subgrafo contra el contrato). `Bd` apaga PostgreSQL al soltarse: guardarla en una variable.
- `Dockerfile` (distroless con glibc, sin root) y `compose.precios.yaml` (lo incluye `plataforma`; imágenes en `versions.env`). La versión de Rust va en `rust-toolchain.toml` y en `SV_IMG_RUST`: cambiarlas juntas.

- `crates/sv-calculo` — motor puro, sin E/S (ADR-013; design §4). `calcular(&Contexto, &[Linea]) -> Result<Documento, Rechazo>`; `motor.rs` (precio → descuento → ISC → IGV → ICBPER → totales), `promociones.rs` (condición y alcance), `redondeo.rs` (HALF_UP y aritmética con control de desborde), `modelo.rs`.
  - Decimal siempre (`rust_decimal`); `float_arithmetic`, `unwrap`, `panic` e indexar son errores de clippy fuera de las pruebas.
  - Listas con impuesto: el total es el precio y los impuestos salen por diferencia (R418). El descuento se calcula en la base de la lista (R419) y se informa sin impuestos.
  - El servicio decide la lista, las promociones activas del establecimiento, los permisos y el tope; el motor solo calcula. Una línea con error rechaza el documento, con un código por línea.
  - Pruebas: `tests/fixtures.rs` (casos dorados, comparación exacta del JSON), `tests/propiedades.rs` (`proptest`, 10 000 casos por propiedad), `tests/limites.rs` (negativos y desborde).
  - **Cambiar un importe esperado es cambiar una regla de negocio:** primero la decisión en `preguntas.md`, luego el caso en `contratos`, `task contratos:sync` y al final el motor.
- `crates/sv-plataforma` — `libs-go` en Rust: mismo DDL, sobre, *claims*, motivos y nombres de métricas (`sv.*`). Un cambio de comportamiento se hace en los dos.
  - `config`: `Entorno` por prefijo `SV_*`; `terminar` informa todos los errores juntos. `obs::iniciar` va **primero**: las métricas se atan al proveedor global en su primer uso.
  - `datos`: `abrir`, `migrar` (DDL común y luego el del servicio, con rol owner y *advisory lock*) y `TxTenant` (`SET LOCAL app.tenant_id`; sin `confirmar` se revierte). Todo acceso a tablas con RLS va por `TxTenant`; `iniciar_instantanea` para leer por páginas. `sqlx` valida el *checksum*: una migración aplicada no se edita.
  - `eventos`: `encolar(&mut TxTenant, …)`, `correr_relay` (rol `<svc>_relay`, pool ≥ 3), `consumir` (inbox, reintentos, DLQ `sv.dlq.<ctx>.>`).
  - `auth`: `Verificador` (JWKS), `autenticar`/`exigir` (axum), `CapaGrpc` (tonic), `tenant_de_servicio` (tenant explícito, solo servicios), `FuenteToken` (token saliente `client_credentials`, en caché). ES512 no se admite.
  - `idem`: `Idempotency-Key`, como `libs-go/idem`. El comando corre en su propia tarea: termina aunque el cliente se desconecte (R464).
  - `salud`: `/health/live` y `/health/ready`. `peticion::CapaTraza`: *span* por petición HTTP o gRPC; va por fuera de la autenticación.
  - `testkit` (*feature*, solo `dev-dependencies`): PostgreSQL y NATS, `IdpFalso` y `Bateria` (batería de seguridad; obligatoria en cada endpoint protegido).
  - Pruebas: `vectores` (mismo resultado que Go, `contratos/fixtures/auth`), `auth`, `datos`, `eventos`, `caos` (NATS detenido y métricas).
  - `.gitleaks.toml` exceptúa la regla `jwt` solo en los vectores.
- `crates/xtask` — tareas de desarrollo (copias con manifiesto).

## Reglas de oro

- No modificar nada fuera de `sisventas-v2/`. El legado (`Angular-Frontend`, `Java-Backend`, `bd`) es solo lectura.
- Sin secretos en git: `.env`, certificados y llaves están en `.gitignore`; `gitleaks detect` debe salir limpio. No copiar secretos del legado.
- E/S no bloqueante, deadlines y cancelación (ADR-007). Multiempresa: tenant del token + RLS (ADR-005).
- Si una decisión no está en la spec o en una ADR aceptada: detenerse y preguntar.
- Rama principal `master`. Una tarea de `tasks.md` = una rama `tarea/<spec>-<Tn>` = un PR. Commits convencionales. Sin merge sin revisión del usuario.
- Al terminar una tarea: marcar la casilla en `.specs/<spec>/tasks.md`, actualizar `trazabilidad.md`/`preguntas.md` si corresponde y este archivo si cambian comandos o convenciones.
