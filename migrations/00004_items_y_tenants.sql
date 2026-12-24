-- Ítems quitados y lista de empresas para SolicitarSnapshots (06-precios-promociones T5).

-- Quitar un ítem deja la fila con valor NULL: su versión sigue subiendo. Si se borrara, al volver a poner el
-- precio empezaría en 1 y las réplicas (eventos y PreciosSnapshot) lo descartarían por antiguo.
ALTER TABLE items_lista ALTER COLUMN valor DROP NOT NULL;
DO $$
BEGIN
  EXECUTE format('REVOKE DELETE, TRUNCATE ON items_lista FROM %I', current_database() || '_app');
END
$$;

-- Empresas conocidas: las que tienen la réplica de módulos o listas. RLS deja ver a precios_app solo la
-- empresa fijada; precios_tenants() corre como el owner (SECURITY DEFINER) y devuelve solo los ids, como
-- catalogo_tenants(). RLS está forzada también para el owner: la política le deja leer esas dos tablas (como
-- dueño ya podía desactivarla: no gana privilegios).
DO $$
DECLARE tabla text;
BEGIN
  FOREACH tabla IN ARRAY ARRAY['r_tenant', 'listas_precios'] LOOP
    EXECUTE format('CREATE POLICY lectura_owner ON %I FOR SELECT TO %I USING (true)', tabla, current_user);
  END LOOP;
END
$$;
CREATE FUNCTION precios_tenants() RETURNS SETOF uuid
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public
AS $fn$
  SELECT tenant_id FROM public.r_tenant
  UNION SELECT tenant_id FROM public.listas_precios
  ORDER BY 1
$fn$;
REVOKE ALL ON FUNCTION precios_tenants() FROM PUBLIC;
DO $$
BEGIN
  EXECUTE format('GRANT EXECUTE ON FUNCTION precios_tenants() TO %I', current_database() || '_app');
END
$$;
