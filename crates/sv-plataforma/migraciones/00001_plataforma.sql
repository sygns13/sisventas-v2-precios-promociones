-- DDL común de cada database de servicio (01-plataforma design §4.1, ADR-005, ADR-015).
-- Lo aplica datos.Migrate con el rol <svc>_owner, antes de las migraciones del servicio.
-- Convención de roles (plataforma/postgres/init/10-databases.sh): <database>_app, <database>_relay.

-- Plantilla RLS por tenant (ADR-005 regla 1). Uso en una migración del servicio:
--   SELECT plataforma.habilitar_rls('productos');
-- La tabla debe tener "tenant_id uuid NOT NULL". NULLIF: tras un SET LOCAL en una
-- transacción anterior, la conexión del pool queda con app.tenant_id = '' (no NULL);
-- sin NULLIF el cast fallaría en vez de devolver cero filas.
CREATE FUNCTION plataforma.habilitar_rls(tabla regclass) RETURNS void
LANGUAGE plpgsql AS $fn$
BEGIN
  EXECUTE format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY', tabla);
  EXECUTE format('ALTER TABLE %s FORCE ROW LEVEL SECURITY', tabla);
  EXECUTE format(
    $p$CREATE POLICY tenant ON %s
         USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
         WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)$p$,
    tabla);
END
$fn$;
REVOKE ALL ON FUNCTION plataforma.habilitar_rls(regclass) FROM PUBLIC;

-- Outbox transaccional (ADR-015): id = UUIDv7 = CloudEvents id = Nats-Msg-Id.
CREATE TABLE outbox (
  id            uuid PRIMARY KEY,
  tenant_id     uuid NOT NULL,
  subject       text NOT NULL,              -- sv.<ctx>.<evento>.v1
  tipo          text NOT NULL,              -- pe.sisventas.<ctx>.<Evento>.v1
  payload       jsonb NOT NULL,             -- sobre CloudEvents completo
  trace_context text,
  creado_en     timestamptz NOT NULL DEFAULT now(),
  publicado_en  timestamptz
);
CREATE INDEX outbox_pendientes ON outbox (creado_en) WHERE publicado_en IS NULL;
SELECT plataforma.habilitar_rls('outbox');

-- Inbox del consumidor idempotente. tenant_id permite RLS: el consumidor fija
-- app.tenant_id desde el evento antes de insertar (H-PLT-04).
CREATE TABLE inbox (
  tenant_id    uuid NOT NULL,
  consumidor   text NOT NULL,
  event_id     uuid NOT NULL,
  procesado_en timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumidor, event_id)
);
SELECT plataforma.habilitar_rls('inbox');

-- Respuestas de comandos REST con Idempotency-Key.
CREATE TABLE idempotencia (
  tenant_id  uuid NOT NULL,
  clave      text NOT NULL,
  hash_req   bytea NOT NULL,
  respuesta  jsonb NOT NULL,
  estado     smallint NOT NULL,
  creado_en  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, clave)
);
SELECT plataforma.habilitar_rls('idempotencia');

-- El relay (BYPASSRLS) publica los eventos de todos los tenants: solo lee y
-- marca outbox (R39). El rol _app recibe DML por los privilegios por defecto.
DO $$
BEGIN
  EXECUTE format('GRANT SELECT, UPDATE ON outbox TO %I', current_database() || '_relay');
END
$$;
