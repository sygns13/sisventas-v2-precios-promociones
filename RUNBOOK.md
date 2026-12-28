# Runbook — precios

Operación del servicio `precios` (06-precios-promociones T10). Spec: `.specs/06-precios-promociones/` (design §3 contratos,
§4 cálculo, §5 eventos, §6.2 job, §7 configuración). Comandos en PowerShell (Windows) o bash (Linux/CI), desde la raíz de
este repo, salvo que se diga otra cosa. URLs locales: API `https://app.sisventas.localhost/api/precios`, Grafana
`https://grafana.sisventas.localhost`. Contenedor: `sisventas-v2-precios-1` (distroless, sin shell: solo `/precios …`).

- **Códigos de salida:** `task` devuelve 201 cuando falla un comando; `task -x …` devuelve el real.
- **`<uuid>` de un tenant** (= `empresas.id` de Organización):
  `task -d ../plataforma db:psql SVC=organizacion ROL=plataforma -- -c "select id, ruc, razon_social from empresas order by razon_social"`.
- **SQL de un tenant** (con el rol `app` y sin `app.tenant_id` no se ve ninguna fila). Solo lectura; los cambios van por la
  API. En adelante, "SQL de un tenant: `<consulta>`" es esto:
  `task -d ../plataforma db:psql SVC=precios -- -c "select set_config('app.tenant_id','<uuid>',false)" -c "<consulta>"`.
- El rol `owner` ve `listas_precios` y `r_tenant` de **todas** las empresas, y las demás tablas no: para mirar una empresa,
  usar `app`.

## 1. Levantar el servicio desde cero

Requisitos: Docker, `task` (go-task), `mkcert`, `git`, PowerShell 5.1+ o pwsh; Go 1.26 para `task e2e` y `rustup` para
compilar fuera de Docker.

1. Repos hermanos en una misma carpeta (compose y Taskfiles usan rutas `../`):

   ```powershell
   mkdir sisventas-v2; cd sisventas-v2
   foreach ($r in 'plataforma','libs-go','identidad','ping','organizacion','catalogo','clientes','precios-promociones') {
     git clone "https://github.com/sygns13/sisventas-v2-$r.git" $r
   }
   ```

   `ping` y `clientes` solo hacen falta porque `plataforma/compose.servicios.yaml` incluye sus fragmentos. `contratos`, solo
   para `task contratos:sync`.
2. `task -d ../plataforma setup` (una vez): `.env` con contraseñas al azar y certificado mkcert. Nada va a git. En Linux/CI
   basta `task -d ../plataforma env` y `task -d ../plataforma certs`.
3. En una máquina nueva, primero `task -d ../plataforma up` (crea las redes, R256). Luego `task -d ../plataforma up:precios`:
   infra, observabilidad, identidad, `organizacion`, `catalogo` y `precios` (espera `/health/ready`). Las migraciones corren
   al arrancar, con el rol `_owner`. Después de cambiar código: `task up`.
4. Semilla sintética para la e2e (idempotente): `task -d ../identidad k6 -- semilla.js`.
5. Verificar: `docker ps` muestra `sisventas-v2-precios-1 (healthy)` y `task e2e` pasa.

`TestE2E_Flujo` usa la empresa B de la semilla: crea un producto, una lista y una promoción de volumen, y comprueba que el
simulador y `Cotizar` dan los mismos importes. Borra lo que crea; en B quedan la empresa, el IGV y el módulo `PROMOCIONES`.

| Síntoma | Causa / solución |
|---|---|
| `falta plataforma/.env` | `task -d ../plataforma setup` (o `env`) |
| `network sv-internal declared as external, but could not be found` | Máquina nueva: `task -d ../plataforma up` y repetir |
| Linux: 404 o `tls: unrecognized name` por Traefik | Permisos del socket de Docker y de la llave TLS (R257): ver `../organizacion/RUNBOOK.md` §1 |
| El servicio no queda *healthy* | `/health/ready` exige BD, NATS y el JWKS del IdP (ni Catálogo ni Organización): `task logs`; si falta el realm, `task -d ../identidad import` |
| Reinicia al arrancar | El log `terminó con error` dice por qué: variables faltantes (todas juntas) o PostgreSQL caído. Se recupera solo cuando vuelve PostgreSQL |
| e2e: `el IGV y el módulo PROMOCIONES de B en la réplica` | La réplica no siguió a Organización: §2 |
| e2e: `conectar como precios_*` | Puertos de PostgreSQL sin publicar: `SV_PUBLICAR_PUERTOS=1` en `../plataforma/.env` |

## 2. Réplicas de Catálogo y Organización

`precios` calcula con copias propias de productos, unidades, categorías, marcas (Catálogo), tasas, módulos y establecimientos
(Organización). Se llenan con eventos; una fila solo la reemplaza una versión mayor.

**Cargar o reparar** (servicio nuevo, evento perdido, BD restaurada). Repetirlo es seguro:

```powershell
task replicas -- -tenant <uuid>        # uno o varios (-tenant repetible)
```

**Al desplegar la migración `00008`** (ISC sistema 03, `06` T11): las empresas con productos de ese sistema necesitan `task replicas`
una vez. Hasta entonces esas líneas se rechazan con `SIN_PRECIO_SUGERIDO` (R517).

Muestra `snapshots encolados: organizacion=1 catalogo=N` (uno por página) y las réplicas quedan al día en segundos. `-tenant`
es obligatorio: para todas las empresas, `task snapshots` en `../organizacion` y en `../catalogo` (sesión platform-admin).

| Error de `task replicas` | Qué hacer |
|---|---|
| `Organización: …` o `Catálogo: …` con `requested entity was not found` | El tenant no existe ahí. Catálogo solo conoce a las empresas que ya tienen algún dato suyo: si es nueva, no hay nada que traer |
| Fallo al pedir el token, o sin permiso | Secreto o permisos de `svc-precios`: §7 y `politica.yaml` de esos servicios |
| No conecta o no responde | Servicio caído: levantarlo y repetir |

Comprobar una empresa. SQL de un tenant:
`select (select count(*) from r_productos) productos, (select count(*) from r_establecimientos) establecimientos, (select count(*) from r_tasas) tasas, (select promociones_on from r_tenant) promociones`.
`promociones` vacío = la réplica nunca recibió los módulos: se comporta como apagado.

Un producto recién creado que aún no está en la réplica se pide a Catálogo en el momento (cuenta `svc-precios`). Si Catálogo
no responde: 503 en REST, `UNAVAILABLE` en gRPC, y `Catálogo no disponible` en el log. Los demás productos no se ven afectados.

## 3. Promociones: por qué se aplica o no

El motor evalúa la vigencia en cada cotización; no espera al job. Si una promoción no se aplica, revisar en orden:

1. **Módulo `PROMOCIONES`** encendido en la réplica (SQL de §2). Apagado = ninguna promoción.
2. **Vigencia, pausa y establecimientos.** SQL de un tenant:
   `select id, nombre, tipo, regla, pausada, vigente_desde, vigente_hasta, todos_establecimientos, publicada, version from promociones order by creado_en desc limit 20`.
   `vigente_hasta` es exclusive. Con una fecha de documento que no es la de hoy, cuentan las que rigen en algún momento de ese
   día (R471).
3. **Condición.** `VOLUMEN` compara `cantidadMinimaBase` con unidades **base** (cantidad × factor); `COMBO` exige los otros
   productos en el mismo documento.
4. **Ganó otra.** No se acumulan: gana el mayor descuento, sea de otra promoción o manual (PRE-R4). `origen_descuento` y
   `promocion_id` de la respuesta dicen cuál.

Para reproducirlo sin una venta: `POST /simular` usa el mismo motor.

**Job de vigencias** (cada minuto, una instancia por empresa). Solo anuncia: sube la versión y publica `PromocionPublicada` o
`PromocionFinalizada`; el log dice `vigencias anunciadas`. Promociones cuyo anuncio está pendiente (rol `app`, sin fijar
empresa; vacío = al día):

```powershell
task -d ../plataforma db:psql SVC=precios -- -c "select precios_vigencias_pendientes(now()) as tenant"
```

Si un tenant sigue ahí más de dos minutos: buscar `no se anunciaron vigencias` o `job de vigencias` en el log. Las ventas no se
ven afectadas; Reportes y el aviso en pantalla, sí.

**Caché.** Promociones, tasas, topes, módulo e ICBPER se guardan en memoria por empresa. Un `NOTIFY` de PostgreSQL la descarta
al confirmar cada cambio; si se pierde (log `sin avisos de cambios: la caché solo vence por tiempo`), vence a los 60 s. Para
vaciarla ya: `docker restart sisventas-v2-precios-1`.

## 4. Listas y precios

Orden de resolución: precio propio en la lista del establecimiento → precio propio en la predeterminada → derivado por factor
(primero la del establecimiento). SQL de un tenant:

- listas: `select id, nombre, predeterminada, activo, incluye_impuesto, derivar_por_factor, vigente_desde, vigente_hasta, version from listas_precios order by predeterminada desc, nombre`;
- precios de un producto:
  `select l.nombre lista, u.nombre unidad, i.valor, i.version, i.actualizado_en, i.actualizado_por from items_lista i join listas_precios l on l.id = i.lista_id left join r_producto_unidades u on u.id = i.producto_unidad_id where i.producto_id = '<producto>'`.
  `valor` vacío = precio quitado (R459). `actualizado_por` es el `sub` del usuario en Keycloak.

No se borran listas ni promociones: se desactivan o se pausan. La predeterminada no se desactiva: primero, hacer predeterminada
otra. No se puede cambiar `incluyeImpuesto` en una lista con precios (R460): crear otra lista.

## 5. `Cotizar` rechaza o falla

Ventas y Compras llaman por gRPC a `precios:9090` (solo en `sv-internal`, solo cuentas de servicio).

| Estado gRPC | Significado | Qué hacer |
|---|---|---|
| `INVALID_ARGUMENT` | Petición mal formada; el mensaje empieza por el campo | Error del cliente: corregirlo ahí |
| `UNAUTHENTICATED`, `PERMISSION_DENIED` | Token vencido, de un usuario, o de una cuenta sin ese permiso (`politica.yaml`) | Revisar la cuenta de servicio del cliente |
| `FAILED_PRECONDITION`, `NOT_FOUND` | Alguna línea no se puede calcular: `DetalleRechazo` trae un código por línea (abajo) | Corregir el dato |
| `UNAVAILABLE` | Falta un producto en la réplica y Catálogo no responde | §2 |
| `DEADLINE_EXCEEDED`, `CANCELLED` | Venció el plazo del cliente (Ventas: 300 ms) | §8, duración |

| Código por línea | Causa habitual y arreglo |
|---|---|
| `SIN_PRECIO` | Sin precio propio ni derivado, o ninguna lista vigente en esa fecha: §4 |
| `SIN_TASA_VIGENTE` | Falta el IGV vigente en la fecha: registrarlo en Organización; si ya está, §2 |
| `SIN_MONTO_ICBPER` | Fecha fuera de los tramos de `montos_icbper` (dato nacional): se agrega en `contratos` y con una migración |
| `PRODUCTO_DESCONOCIDO`, `PRODUCTO_INACTIVO`, `UNIDAD_INVALIDA` | El producto o la unidad no existe o está de baja en Catálogo. Si allí está bien, §2 |
| `DESCUENTO_SUPERA_TOPE` | Tope del rol (`PUT /politica-descuento`; al inicio, vendedor y cajero 10 %) |
| `DESCUENTO_SUPERA_LINEA`, `DESCUENTO_INVALIDO`, `CANTIDAD_INVALIDA`, `PRECIO_INVALIDO`, `DESBORDE` | Valores de la petición |
| `AFECTACION_NO_SOPORTADA` | Dato fiscal del producto en Catálogo: solo se calculan las afectaciones 10, 20 y 30 |
| `SIN_PRECIO_SUGERIDO` | Producto con ISC sistema 03 sin precio sugerido al público: registrarlo en Catálogo (`PUT /productos/{id}`). Si allí está, §2 |
| `ISC_SUPERA_VALOR` | El ISC del sistema 02 o 03 no depende del precio cobrado y no cabe en el valor de la línea: precio muy bajo o descuento muy alto |

**Un importe parece mal calculado:** no corregir el motor de inmediato. Reproducirlo con `/simular` y compararlo con el caso
parecido de `contratos/fixtures/calculo`. Cambiar un importe esperado es cambiar una regla de negocio (`CLAUDE.md`).

## 6. Eventos

**Publicados** (stream `PRECIOS`): `PrecioActualizado`, `ListaPreciosActualizada`, `PromocionPublicada`,
`PromocionFinalizada`, `PreciosSnapshot`. Pendientes de publicar (0 en segundos):

```powershell
task -d ../plataforma db:psql SVC=precios ROL=relay -- -c "select count(*) as pendientes, min(creado_en) as desde from outbox where publicado_en is null"
```

Si no baja: NATS caído o un subject sin stream. Ver `task logs` y `sv_outbox_errores_total{motivo}`; los streams se recrean con
`task -d ../plataforma nats:streams`. No se pierde nada: el relay sigue solo.

**`PreciosSnapshot`:** solo por gRPC (`SolicitarSnapshots`), con `svc-reportes` o, en local, `svc-migracion`. No hay comando de
operador hasta que exista un consumidor (P-PRE-09).

**Consumidos:** `precios-catalogo` (stream `CATALOGO`) y `precios-organizacion` (stream `ORGANIZACION`). Un evento que falla 5
veces, o uno que no cumple el contrato al primer intento, va a `sv.dlq.<consumidor>` (stream `DLQ`, 90 días) y dispara la alerta
"Eventos en la DLQ". En `../plataforma` (bash; usa el usuario `admin` de NATS):

```bash
natssh() { docker compose --env-file versions.env --env-file .env --profile infra --profile nats-init run --rm --no-deps -T --entrypoint sh nats-init -c "$1"; }
natssh 'nats consumer info CATALOGO precios-catalogo'      # Unprocessed Messages = atraso; Redelivered = reintentos
natssh 'nats stream get DLQ -S sv.dlq.precios-catalogo'    # último descartado, con Sv-Dlq-Motivo y Sv-Dlq-Subject
```

Corregida la causa (normalmente, desplegar un arreglo), **no hace falta reenviar** el evento: `task replicas` (§2) trae el estado
completo de la empresa.

## 7. Rotar el secreto de `svc-precios`

Lo usa `precios` para llamar a Catálogo y Organización (`SV_IDP_CLIENT_PRECIOS_SECRET` en `../plataforma/.env`). Mismos pasos que
`../organizacion/RUNBOOK.md` §5 con esa variable: borrar la línea, `task -d ../plataforma env`, `task -d ../identidad import` y,
enseguida, `task up`. Entre los dos últimos solo pueden fallar los productos que aún no están en la réplica (503) y
`task replicas`. Verificar con `task replicas -- -tenant <uuid>`.

## 8. Diagnóstico y rendimiento

- Logs: `task logs` (los sigue) o `docker logs --since 5m sisventas-v2-precios-1`. JSON. Las
  trazas, en Grafana → Tempo (`service.name = precios`; `lineas.count` en las cotizaciones).
- Salud: `docker inspect --format '{{.State.Health.Status}}' sisventas-v2-precios-1`.
- Métricas (Grafana → Explore → Prometheus, `service_name="precios"`):

| Métrica | Para qué |
|---|---|
| `precios_cotizar_duracion_seconds_*` (`resultado` = `ok`, `rechazo`, `peticion`, `error`, `cancelada`) | PRE-NF1: p95 < 20 ms con 50 líneas. `cancelada` = el cliente no esperó |
| `precios_cotizar_lineas_*` | Tamaño de los documentos |
| `precios_cache_aciertos_ratio` | Cerca de 1 con tráfico continuo; bajo = muchos cambios o pocas ventas |
| `sv_outbox_latencia_seconds_*`, `sv_outbox_errores_total`, `sv_eventos_procesados_total`, `sv_eventos_dlq_total` | §6 |
| `http_server_request_duration_seconds_*`, `rpc_server_call_duration_seconds_*` | REST, GraphQL y gRPC |

p95 de `Cotizar`: `histogram_quantile(0.95, sum by (le) (rate(precios_cotizar_duracion_seconds_bucket[5m])))`.

- **Más lento de lo normal:** comparar con `task rendimiento` (sin otra carga: ≈ 4 ms). Si solo pasa con una empresa recién
  cargada, sospechar del plan de PostgreSQL (`CLAUDE.md`, `00006`): `ANALYZE` lo confirma, pero el arreglo va en la consulta.
- **Límite de CPU:** el servicio crea sus hilos al arrancar, según las CPU que ve. Tras cambiar el límite, reiniciarlo.
- Errores esperables de la API: 409 (`Idempotency-Key` en curso), 412 (`If-Match` viejo: volver a leer), 422 (por campo; si es
  del cálculo, con `codigo` de §5) y 503 (Catálogo, §2).

## 9. Recargar la migración del legado (solo local, R18)

Desde `../migracion-datos`: `task precios -- --verificar`, después de `organizacion` y `catalogo`. Es idempotente, pero **devuelve
los precios del legado**; lo creado en la v2 se conserva (R498). Si cambiaron los `tenant_id` (tras su `task test:integracion`):
`task precios:vaciar` lista lo que borraría y `task precios:vaciar -- --si` lo borra, también las listas, promociones y topes
creados a mano en esas empresas.
