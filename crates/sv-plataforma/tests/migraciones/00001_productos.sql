-- Tabla de negocio de prueba con la plantilla RLS (ADR-005).
CREATE TABLE productos (
  tenant_id uuid NOT NULL,
  id        uuid NOT NULL,
  nombre    text NOT NULL,
  version   bigint NOT NULL DEFAULT 1,
  PRIMARY KEY (tenant_id, id)
);
SELECT plataforma.habilitar_rls('productos');
