-- Búsquedas por id que no dependen de las estadísticas (PRE-NF1). Ningún índice
-- empieza por tenant_id: con él, si PostgreSQL cree que la empresa tiene una fila
-- (empresa recién cargada), filtrar solo por empresa le cuesta lo mismo que buscar
-- por id, y recorría todas sus unidades por cada línea de la cotización.
ALTER TABLE r_producto_unidades
  DROP CONSTRAINT r_producto_unidades_pkey,
  ADD PRIMARY KEY (id, tenant_id);
DROP INDEX r_producto_unidades_por_producto;
CREATE INDEX r_producto_unidades_por_producto ON r_producto_unidades (producto_id);
