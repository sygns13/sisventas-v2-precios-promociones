-- Vigencia de las promociones y avisos para la caché (06-precios-promociones T6).

-- Rige desde vigente_desde (inclusive) hasta vigente_hasta (exclusive).
CREATE FUNCTION promocion_activa(pausada boolean, desde timestamptz, hasta timestamptz, ahora timestamptz)
RETURNS boolean LANGUAGE sql IMMUTABLE
RETURN NOT pausada AND desde <= ahora AND ahora < hasta;

-- Lo último que se anunció: true = PromocionPublicada, false = PromocionFinalizada o nada. Si no coincide con
-- promocion_activa, falta un evento: lo emiten el job de vigencia o el siguiente comando.
ALTER TABLE promociones ADD COLUMN publicada boolean NOT NULL DEFAULT false;

-- Empresas con eventos por emitir, para el job. Como precios_tenants(): corre como el owner y devuelve solo ids.
DO $$
BEGIN
  EXECUTE format('CREATE POLICY lectura_owner ON promociones FOR SELECT TO %I USING (true)', current_user);
END
$$;
CREATE FUNCTION precios_vigencias_pendientes(ahora timestamptz) RETURNS SETOF uuid
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public
AS $fn$
  SELECT DISTINCT p.tenant_id FROM public.promociones p
   WHERE p.publicada <> public.promocion_activa(p.pausada, p.vigente_desde, p.vigente_hasta, ahora)
   ORDER BY 1
$fn$;
REVOKE ALL ON FUNCTION precios_vigencias_pendientes(timestamptz) FROM PUBLIC;
DO $$
BEGIN
  EXECUTE format('GRANT EXECUTE ON FUNCTION precios_vigencias_pendientes(timestamptz) TO %I',
                 current_database() || '_app');
END
$$;

-- Aviso a todas las instancias, al confirmar, de que cambió lo que guardan en caché. El dato es la empresa: RLS
-- obliga a fijar app.tenant_id para escribir. Por sentencia: un aviso de más solo cuesta una lectura.
CREATE FUNCTION avisar_condiciones() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
  PERFORM pg_notify('precios_condiciones', coalesce(current_setting('app.tenant_id', true), ''));
  RETURN NULL;
END
$fn$;
DO $$
DECLARE tabla text;
BEGIN
  FOREACH tabla IN ARRAY ARRAY['promociones', 'promocion_establecimientos', 'politica_descuento', 'r_tasas',
                               'r_tenant'] LOOP
    EXECUTE format('CREATE TRIGGER avisar AFTER INSERT OR UPDATE OR DELETE ON %I
                    FOR EACH STATEMENT EXECUTE FUNCTION avisar_condiciones()', tabla);
  END LOOP;
END
$$;
