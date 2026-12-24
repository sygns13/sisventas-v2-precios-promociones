-- Esquema de Precios y promociones (06-precios-promociones design §2; ADR-005, ADR-012, ADR-013).
-- El DDL común (outbox, inbox, idempotencia, plataforma.habilitar_rls) lo aplica antes
-- sv_plataforma::datos::migrar, con historial aparte. El rol _app recibe DML por los privilegios por
-- defecto del owner. Las FK son compuestas con tenant_id: una FK simple no respeta RLS.

CREATE TABLE listas_precios (
  id                 uuid PRIMARY KEY,
  tenant_id          uuid NOT NULL,
  nombre             text NOT NULL CHECK (nombre <> ''),
  moneda             char(3) NOT NULL DEFAULT 'PEN',
  incluye_impuesto   boolean NOT NULL DEFAULT false,                      -- ADR-013, por lista
  predeterminada     boolean NOT NULL DEFAULT false,
  derivar_por_factor boolean NOT NULL DEFAULT false,                      -- L2
  redondeo_derivado  text NOT NULL DEFAULT 'TRUNCAR_2' CHECK (redondeo_derivado IN ('TRUNCAR_2', 'HALF_UP_2')),
  vigente_desde      date NOT NULL,
  vigente_hasta      date,                                                -- inclusive
  activo             boolean NOT NULL DEFAULT true,
  version            integer NOT NULL DEFAULT 1 CHECK (version >= 1),     -- concurrencia optimista (ETag)
  legacy_ref         text,
  creado_en          timestamptz NOT NULL DEFAULT now(),
  actualizado_en     timestamptz NOT NULL DEFAULT now(),
  creado_por         text,
  actualizado_por    text,
  UNIQUE (tenant_id, id),                                                 -- destino de las FK
  CHECK (vigente_hasta >= vigente_desde),
  CONSTRAINT listas_predeterminada_activa CHECK (activo OR NOT predeterminada)   -- PRE-R1
);
CREATE UNIQUE INDEX listas_nombre ON listas_precios (tenant_id, lower(nombre));
CREATE UNIQUE INDEX listas_una_predeterminada ON listas_precios (tenant_id) WHERE predeterminada;   -- PRE-R1

-- Sin filas = la lista está disponible para todos.
CREATE TABLE lista_establecimientos (
  tenant_id          uuid NOT NULL,
  lista_id           uuid NOT NULL,
  establecimiento_id uuid NOT NULL,
  PRIMARY KEY (lista_id, establecimiento_id),
  FOREIGN KEY (tenant_id, lista_id) REFERENCES listas_precios (tenant_id, id)
);
CREATE INDEX lista_establecimientos_por_establecimiento ON lista_establecimientos (tenant_id, establecimiento_id);

CREATE TABLE items_lista (
  id                 uuid PRIMARY KEY,
  tenant_id          uuid NOT NULL,
  lista_id           uuid NOT NULL,
  producto_id        uuid NOT NULL,
  producto_unidad_id uuid NOT NULL,
  valor              numeric(18,6) NOT NULL CHECK (valor >= 0),           -- en la base de la lista
  version            integer NOT NULL DEFAULT 1 CHECK (version >= 1),
  actualizado_en     timestamptz NOT NULL DEFAULT now(),
  actualizado_por    text,
  CONSTRAINT items_unico UNIQUE (lista_id, producto_unidad_id),           -- PRE-R2
  FOREIGN KEY (tenant_id, lista_id) REFERENCES listas_precios (tenant_id, id)
);
CREATE INDEX items_por_unidad ON items_lista (tenant_id, producto_unidad_id);

CREATE TABLE promociones (
  id                     uuid PRIMARY KEY,
  tenant_id              uuid NOT NULL,
  nombre                 text NOT NULL CHECK (nombre <> ''),
  tipo                   text NOT NULL CHECK (tipo IN ('VOLUMEN', 'COMBO', 'CATEGORIA', 'MARCA', 'PRODUCTO')),
  regla                  jsonb NOT NULL CHECK (jsonb_typeof(regla) = 'object'),   -- contratos/esquemas/promociones
  beneficio_tipo         text NOT NULL CHECK (beneficio_tipo IN ('PORCENTAJE', 'MONTO_UNITARIO')),
  beneficio_valor        numeric(18,6) NOT NULL CHECK (beneficio_valor > 0),
  vigente_desde          timestamptz NOT NULL,
  vigente_hasta          timestamptz NOT NULL,
  pausada                boolean NOT NULL DEFAULT false,
  todos_establecimientos boolean NOT NULL DEFAULT true,
  version                integer NOT NULL DEFAULT 1 CHECK (version >= 1),
  creado_en              timestamptz NOT NULL DEFAULT now(),
  actualizado_en         timestamptz NOT NULL DEFAULT now(),
  creado_por             text,
  actualizado_por        text,
  UNIQUE (tenant_id, id),
  CHECK (vigente_hasta > vigente_desde),
  CHECK (beneficio_tipo <> 'PORCENTAJE' OR beneficio_valor <= 100)
);
CREATE INDEX promociones_vigencia ON promociones (tenant_id, vigente_hasta);

CREATE TABLE promocion_establecimientos (
  tenant_id          uuid NOT NULL,
  promocion_id       uuid NOT NULL,
  establecimiento_id uuid NOT NULL,
  PRIMARY KEY (promocion_id, establecimiento_id),
  FOREIGN KEY (tenant_id, promocion_id) REFERENCES promociones (tenant_id, id)
);

-- Tope del descuento manual (PRE-R6); null o sin fila = sin tope adicional.
CREATE TABLE politica_descuento (
  tenant_id       uuid NOT NULL,
  rol             text NOT NULL CHECK (rol <> ''),
  tope_porcentaje numeric(5,2) CHECK (tope_porcentaje BETWEEN 0 AND 100),
  PRIMARY KEY (tenant_id, rol)
);

SELECT plataforma.habilitar_rls(t::regclass)
  FROM unnest(ARRAY['listas_precios', 'lista_establecimientos', 'items_lista', 'promociones',
                    'promocion_establecimientos', 'politica_descuento']) AS t;

-- Listas y promociones se desactivan o se pausan; no se borran.
DO $$
BEGIN
  EXECUTE format('REVOKE DELETE, TRUNCATE ON listas_precios, promociones FROM %I', current_database() || '_app');
END
$$;
