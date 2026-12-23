# CLAUDE.md — sisventas-v2/precios-promociones

Guía para Claude Code en este repo. Spec: [`../../.specs/06-precios-promociones/`](../../.specs/06-precios-promociones/) (requirements, design, tasks). Reglas generales y ADR: `../../.specs/README.md`, `../../.specs/adr/`.

## Qué es

Servicio Rust `precios` de la v2, dueño de listas de precios, promociones, política de descuento manual y el motor único de cálculo de importes e impuestos (ADR-013). No es dueño de productos (`04`), tasas (`03`), costos (`07`) ni documentos (`09`).

## Reglas de oro

- No modificar nada fuera de `sisventas-v2/`. El legado (`Angular-Frontend`, `Java-Backend`, `bd`) es solo lectura.
- Sin secretos en git: `.env`, certificados y llaves están en `.gitignore`; `gitleaks detect` debe salir limpio. No copiar secretos del legado.
- E/S no bloqueante, deadlines y cancelación (ADR-007). Multiempresa: tenant del token + RLS (ADR-005).
- Si una decisión no está en la spec o en una ADR aceptada: detenerse y preguntar.
- Rama principal `master`. Una tarea de `tasks.md` = una rama `tarea/<spec>-<Tn>` = un PR. Commits convencionales. Sin merge sin revisión del usuario.
- Al terminar una tarea: marcar la casilla en `.specs/<spec>/tasks.md`, actualizar `trazabilidad.md`/`preguntas.md` si corresponde y este archivo si cambian comandos o convenciones.
