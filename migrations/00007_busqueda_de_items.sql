-- Búsqueda de los ítems de una lista (06-precios-promociones T8): en minúsculas y sin tildes, como en Catálogo
-- (R347). Sin columna generada ni índice: solo recorre los ítems de una lista.
CREATE EXTENSION IF NOT EXISTS unaccent;

-- unaccent() es STABLE porque depende del diccionario; con el diccionario fijo, no.
CREATE FUNCTION normalizar_busqueda(texto text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $fn$ SELECT lower(public.unaccent('public.unaccent'::regdictionary, texto)) $fn$;
