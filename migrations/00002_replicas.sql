-- Réplicas de Catálogo (04) y Organización (03) (design §2; ADR-015). Las escriben los consumidores
-- precios-catalogo y precios-organizacion. Cada fila guarda la versión de su entidad: solo la reemplaza
-- una más nueva, venga de un evento o de un snapshot.

CREATE TABLE r_productos (
  tenant_id      uuid NOT NULL,
  id             uuid NOT NULL,
  codigo         text NOT NULL,
  nombre         text NOT NULL,
  categoria_id   uuid NOT NULL,
  marca_id       uuid,
  afectacion_igv text NOT NULL,                 -- SUNAT 07
  codigo_tasa    text,                          -- null = predeterminada del tenant (R199)
  isc            jsonb,                         -- {"sistema", "tasa" | "monto"}; null = no afecto
  icbper         boolean NOT NULL,
  activo         boolean NOT NULL,
  version        integer NOT NULL,              -- cubre también a las unidades
  PRIMARY KEY (tenant_id, id)
);

CREATE TABLE r_producto_unidades (
  tenant_id   uuid NOT NULL,
  id          uuid NOT NULL,
  producto_id uuid NOT NULL,
  nombre      text NOT NULL,
  abreviatura text NOT NULL,
  factor      numeric(18,6) NOT NULL CHECK (factor > 0),   -- unidades base que contiene
  es_base     boolean NOT NULL,
  activo      boolean NOT NULL,
  PRIMARY KEY (tenant_id, id),
  FOREIGN KEY (tenant_id, producto_id) REFERENCES r_productos (tenant_id, id)
);
CREATE INDEX r_producto_unidades_por_producto ON r_producto_unidades (tenant_id, producto_id);

-- Nombres para "aplica a" y filtros. Presentaciones y unidades de medida no se usan aquí.
CREATE TABLE r_referencias (
  tenant_id uuid NOT NULL,
  id        uuid NOT NULL,
  tipo      text NOT NULL CHECK (tipo IN ('CATEGORIA', 'MARCA')),
  nombre    text NOT NULL,
  activo    boolean NOT NULL,
  version   integer NOT NULL,
  PRIMARY KEY (tenant_id, id)
);

CREATE TABLE r_establecimientos (
  tenant_id uuid NOT NULL,
  id        uuid NOT NULL,
  codigo    text NOT NULL,
  nombre    text NOT NULL,
  activo    boolean NOT NULL,
  version   integer NOT NULL,
  PRIMARY KEY (tenant_id, id)
);

-- Organización no borra tasas: las cierra. Cada una se reemplaza según su propia versión.
CREATE TABLE r_tasas (
  tenant_id      uuid NOT NULL,
  id             uuid NOT NULL,
  codigo_tributo text NOT NULL,
  nombre         text NOT NULL,                 -- codigo_tasa del producto
  porcentaje     numeric(5,2) NOT NULL,
  vigente_desde  date NOT NULL,
  vigente_hasta  date,                          -- inclusive
  predeterminada boolean NOT NULL,
  version        integer NOT NULL,              -- constancia en el documento (PRE-R7)
  PRIMARY KEY (tenant_id, id)
);

CREATE TABLE r_tenant (
  tenant_id      uuid PRIMARY KEY,
  promociones_on boolean NOT NULL,              -- módulo PROMOCIONES (ADR-014)
  version        integer NOT NULL               -- versión de los módulos
);

SELECT plataforma.habilitar_rls(t::regclass)
  FROM unnest(ARRAY['r_productos', 'r_producto_unidades', 'r_referencias', 'r_establecimientos',
                    'r_tasas', 'r_tenant']) AS t;
