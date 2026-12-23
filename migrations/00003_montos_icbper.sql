-- Soles de ICBPER por bolsa, con vigencia (R436). Dato nacional: sin tenant ni RLS, y de solo lectura para
-- _app. Copia de contratos/catalogos/icbper/montos.csv (Ley 30884, art. 12.5 y 12.10); la prueba
-- icbper_igual_al_catalogo los compara. Un monto nuevo va en una migración nueva.
CREATE TABLE montos_icbper (
  vigente_desde date PRIMARY KEY,
  vigente_hasta date,                           -- inclusive
  monto         numeric(18,6) NOT NULL CHECK (monto >= 0),
  CHECK (vigente_hasta >= vigente_desde)
);
INSERT INTO montos_icbper (vigente_desde, vigente_hasta, monto) VALUES
  ('2019-08-01', '2019-12-31', 0.10),
  ('2020-01-01', '2020-12-31', 0.20),
  ('2021-01-01', '2021-12-31', 0.30),
  ('2022-01-01', '2022-12-31', 0.40),
  ('2023-01-01', NULL,         0.50);

DO $$
BEGIN
  EXECUTE format('REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON montos_icbper FROM %I', current_database() || '_app');
END
$$;
