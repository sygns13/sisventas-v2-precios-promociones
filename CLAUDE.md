# CLAUDE.md — sisventas-v2/precios-promociones

Guía para Claude Code en este repo. Spec: [`../../.specs/06-precios-promociones/`](../../.specs/06-precios-promociones/) (requirements, design, tasks). Reglas generales y ADR: `../../.specs/README.md`, `../../.specs/adr/`. Operación: [`RUNBOOK.md`](RUNBOOK.md).

## Qué es

Servicio Rust `precios` de la v2, dueño de listas de precios, promociones, política de descuento manual y el motor único de cálculo de importes e impuestos (ADR-013). No es dueño de productos (`04`), tasas (`03`), costos (`07`) ni documentos (`09`).

## Comandos

Requisitos: `rustup` (la versión la fija `rust-toolchain.toml`; en Windows, VS Build Tools con C++), `task`, `gitleaks`, Docker (pruebas de `sv-plataforma` con Testcontainers). Opcionales: `cargo install --locked cargo-llvm-cov cargo-audit` (versiones en `../plataforma/versions.env`).

- `task` — lint, pruebas y secretos. `task build`.
- `task test` — todo. **Una sola prueba:** `task test -- -p sv-calculo --test fixtures casos_dorados`.
- `task lint` — `rustfmt` y `clippy -D warnings`.
- `task cobertura` — workspace ≥ 85 %, como la CI (PRE-NF5). `task auditoria` — RustSec.
- `task test:go` — el cliente Go de `cliente-go/` contra el gRPC, con los casos dorados (`tests/cliente_go.rs` levanta el servicio). Requiere Go. Si cambia `precios.proto`: `task cliente-go:gen`.
- `task rendimiento` — PRE-NF1: p95 de `Cotizar` por gRPC < 20 ms con 50 líneas y 5 promociones (4,1 ms el 2026-12-24); una de las dos empresas queda recién cargada, sin estadísticas. `task carga` — 1 000 cotizaciones/s con k6 contra el compose, con el servicio limitado a 1 vCPU (p95 3,9 ms); siembra una empresa sintética y la borra. Los dos, sin otra carga en la PC.
- `task bench` — `criterion`: el motor con 50 líneas y 5 promociones (≈ 34 µs el 2026-12-23). Medirlo sin otra carga en la PC.
- `task e2e` — `TestE2E_Flujo` contra el compose (`task up:precios` en `../plataforma` y la semilla de `../identidad`): lista y promoción por Traefik, y el simulador igual a `Cotizar`. Requiere Go.
- `task up` — construye y levanta el servicio en el compose (todo junto: `task up:precios` en `../plataforma`). `task replicas -- -tenant <uuid>...` — carga inicial de las réplicas. `task logs`.
- `task contratos:sync` — copia, con manifiesto, lo que se usa de `../contratos` (`fixtures`, `eventos`, `esquemas`, `proto`, `graphql`, `catalogos/icbper`) a `contratos/` y el DDL común de `../libs-go/datos/migraciones` (solo el bloque `Up` de goose) a `crates/sv-plataforma/migraciones`; ejecutarla si cambian. Lo que se copia está en `COPIAS` (`crates/xtask`). `task contratos:verificar` — copias contra su manifiesto e iguales al origen (también corre en `task test`).
- CI (`.github/workflows/ci.yml`): `rust.yml` y `secrets.yml` de plataforma (`@v1`), y el job `grpc` de este repo: cliente Go y p95 (bloquean). `task carga` no corre en la CI (R483). El job `e2e` (`e2e.yml` de plataforma) corre solo en `master` y a mano (R501).

## Arquitectura

*Workspace* de Cargo.

- `crates/precios` — el servicio: `axum` (`/health/*`, REST bajo `/api/precios`, `POST /graphql`), `tonic`, relay, dos consumidores, job de vigencias y avisos de la caché; `servicio.rs` arma todo y lo apaga en orden.
  - Comandos: sin argumentos sirve; `salud` (healthcheck); `replicas -tenant <uuid>...` (pide *snapshots* con la cuenta `svc-precios`, que no puede pedir los de todos).
  - `migrations/` (raíz, `sqlx`): toda tabla con `tenant_id` lleva `plataforma.habilitar_rls` y va en la lista `TABLAS` de `tests/esquema.rs`; las FK son compuestas con `tenant_id`. `montos_icbper` es nacional y de solo lectura: un monto nuevo se agrega al catálogo de `contratos` y en una migración nueva.
    - Las consultas de la cotización buscan por id con `LATERAL … LIMIT 1` y ningún índice de `r_producto_unidades` empieza por `tenant_id` (`00006`): si no, con una empresa nueva, que las estadísticas no conocen, PostgreSQL recorre todas sus filas por cada línea (p95 de 77 ms). Una consulta nueva en ese camino sigue la misma regla.
  - `listas/`: H-PRE-01. Los cambios de cabecera de una empresa van uno tras otro (candado en `cambiar`): así se cumplen PRE-R1 y una sola lista activa por establecimiento y fecha (R456). Los ítems bloquean la lista en modo compartido.
    - `resolver`: una consulta por lote; orden en R455. `resolver_con_datos` trae además lo fiscal en la misma consulta: es la de `ProductoUnidad.precio`. `lista_sin_precio` da la base de un precio manual en una unidad sin precio (R480). El precio final lo da `PrecioLista::precio(factor)` de `sv-calculo`.
    - Quitar un ítem deja `valor = NULL` (R459): toda consulta de `items_lista` filtra `valor IS NOT NULL`, salvo el *snapshot*.
    - `lecturas.rs`: listas e ítems del subgrafo. `buscar` usa la función SQL `normalizar_busqueda` (`00007`; R347: todas las palabras, sin tildes).
    - Un producto o unidad que falta en la réplica se pide a Catálogo (`Remotos::productos`, sin transacción abierta) y se guarda con la misma regla de versión.
  - `promociones/`: H-PRE-02. `publicada` es lo último que se anunció; el job (`vigencia.rs`, cada minuto, una instancia por empresa) y cada comando lo comparan con el estado, suben la versión y encolan el evento en la misma transacción.
    - El estado sale del `Reloj`: en producción, la hora de PostgreSQL (R476); en las pruebas, `Reloj::Fijo`. `vigente_hasta` es exclusive. La condición está en la función SQL `promocion_activa` y en `Estado::en`: cambiarlas juntas.
    - `regla.rs`: la forma la valida el JSON Schema de `contratos/esquemas/promociones` (incluido en el binario); las referencias, la réplica.
  - `descuentos.rs`: topes por rol (PRE-R6). Sin filas rigen los iniciales; guardar escribe los seis roles. `Topes::para` da el más permisivo de los roles que venden (R474).
  - `condiciones.rs`: `CacheCondiciones::consultar` da el `Contexto` del motor. Hay una sola por proceso, para el gRPC, el REST y el subgrafo: la que escucha los avisos. Una tabla nueva que entre en la caché necesita el *trigger* `avisar` (migración `00005`).
  - `cotizacion.rs`: `Cotizador::cotizar` e `impuestos` (H-PRE-03): réplica → precios → condiciones → motor. `unitarios` da el precio con y sin impuesto de una unidad. Los errores de datos (`CodigoServicio`) y los del motor van juntos, uno por línea. Un cálculo largo sale del *executor* (PRE-NF3).
  - `grpc.rs`: valida la petición (`INVALID_ARGUMENT` con el campo), convierte y pone `DetalleRechazo` en los detalles del status. El plazo del cliente (`grpc-timeout`) corta la llamada y libera la conexión. El oyente lleva `with_nodelay` (`servir_grpc`): tonic ignora su `tcp_nodelay` con un oyente propio y en Linux cada respuesta tardaba 40 ms más; en Windows no se nota, solo en la CI.
  - `simulador.rs`: H-PRE-05 sobre `Cotizador`, para `POST /simular` y la consulta `simular`. Los otros productos solo cumplen la condición de un combo (R486).
  - `graphql/`: el subgrafo; el SDL servido debe ser igual al de `contratos` (prueba en `tests/api.rs`).
    - `cargadores.rs`: un `DataLoader` por petición, con la empresa del token. Un campo que se pide por fila va siempre por aquí: `tests/lectura.rs` cuenta las consultas SQL. Un lote espera 1 ms: con la CPU ocupada puede salir en dos (una consulta de más, mismo resultado); una prueba que cuente consultas fija `EsperaLote`.
    - Un campo que admite nulo y puede fallar devuelve `Nulo<T>`: con `Result<Option<T>>`, async-graphql quita la clave en vez de dar `null`. En `_entities` no pone el índice en el `path` del error.
    - Cada resolver y cada entidad empieza por `datos(ctx)` o `cargador(ctx)`, que autorizan.
  - `metricas.rs`: `precios.cotizar.*` y `precios.cache.aciertos` (design §7). Los enteros de un *span* van con signo: sin signo, OpenTelemetry los guarda como texto.
  - `http.rs`: cada ruta declara su permiso; las altas llevan `idempotencia`. `error.rs`: errores RFC 9457; los 422 dan `errors[campo]`.
  - `replicas/`: `precios-catalogo` y `precios-organizacion`. Cada fila guarda la versión de su entidad y solo la reemplaza una mayor, venga de evento o de *snapshot*. Un evento que no cumple el contrato va a la DLQ sin reintentos.
  - `politica.yaml`: permisos por rol y por cuenta de servicio. El gRPC solo acepta cuentas de servicio y exige `tenant_id`; en GraphQL cada consulta exige `precios:leer`.
  - `proto.rs`: lo genera `build.rs` desde `contratos/proto` con `protox` (sin `protoc`).
  - Pruebas: `listas` (H-PRE-01 por HTTP, dos empresas, concurrencia, eventos contra su esquema, *snapshot*; Catálogo falso en `comun/catalogo.rs`; servicio HTTP en `comun/app.rs`), `cotizar` (H-PRE-03 por gRPC: casos dorados con una empresa por caso en `comun/casos.rs`, errores por línea, Catálogo caído, plazo del cliente), `promociones` (H-PRE-02 y H-PRE-04: HTTP, reloj simulado, varios jobs a la vez, caché, importes del diseño), `lectura` (H-PRE-05 y H-PRE-06: subgrafo y simulador, SQL por página con `comun/sql.rs`, simulador igual a los casos dorados), `replicas` (desorden, repetidos, *snapshot* viejo, JetStream), `esquema` (RLS, privilegios, ICBPER), `api` (servicio completo, seguridad, subgrafo contra el contrato). `Bd` apaga PostgreSQL al soltarse: guardarla en una variable.
- `cliente-go/` — módulo Go solo de pruebas; `pb/` es generado y versionado. Los casos que gRPC no puede reproducir están en `EXCLUIDAS` (`comun/casos.rs`), con su motivo.
- `e2e/` — módulo Go aparte (`//go:build e2e`): usa `libs-go/auth/testkit/kc` del directorio hermano, que el job `grpc` no clona. Corre en la empresa B de la semilla, borra lo que crea (`E2E-PRE-*`) y deja el IGV y el módulo `PROMOCIONES` (R502). El gRPC lo llama `cotizar.js` con k6 desde `sv-internal`. Lee las bases con el rol `app`: el owner ve `listas_precios` y `r_tenant` de todas las empresas (`00004`).
- `carga/` — datos sintéticos (los comparten `rendimiento` y `carga`) y el guion de k6. El servicio crea sus hilos según las CPU que ve **al arrancar**: el límite de CPU va en el contenedor desde el inicio; ponerlo después con `docker update`, sin reiniciar, dejó el servicio en ≈ 840/s.
- `Dockerfile` (distroless con glibc, sin root) y `compose.precios.yaml` (lo incluye `plataforma`; imágenes en `versions.env`). La versión de Rust va en `rust-toolchain.toml` y en `SV_IMG_RUST`: cambiarlas juntas.

- `crates/sv-calculo` — motor puro, sin E/S (ADR-013; design §4). `calcular(&Contexto, &[Linea]) -> Result<Documento, Rechazo>`; `motor.rs` (precio → descuento → ISC → IGV → ICBPER → totales), `promociones.rs` (condición y alcance), `redondeo.rs` (HALF_UP y aritmética con control de desborde), `modelo.rs`.
  - Decimal siempre (`rust_decimal`); `float_arithmetic`, `unwrap`, `panic` e indexar son errores de clippy fuera de las pruebas.
  - Listas con impuesto: el total es el precio y los impuestos salen por diferencia (R418). El descuento se calcula en la base de la lista (R419) y se informa sin impuestos.
  - ISC 02 y 03 (`IscLinea::Fijo`): no dependen del precio cobrado ni del descuento. El 03 sale del precio sugerido (R511–R516): factor del IGV a 3 decimales, base a 2 y luego la tasa. `base_isc` es lo que Facturación declara como monto base. `sistema_isc` y `tasa_isc` son la constancia de lo usado (R519): Ventas guarda esos, no los de su réplica.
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
