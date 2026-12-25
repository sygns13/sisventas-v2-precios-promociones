-- Borra solo la empresa sintética de carga/datos.sql.
DELETE FROM promociones WHERE tenant_id = '{TENANT}';
DELETE FROM items_lista WHERE tenant_id = '{TENANT}';
DELETE FROM listas_precios WHERE tenant_id = '{TENANT}';
DELETE FROM r_producto_unidades WHERE tenant_id = '{TENANT}';
DELETE FROM r_productos WHERE tenant_id = '{TENANT}';
DELETE FROM r_tasas WHERE tenant_id = '{TENANT}';
DELETE FROM r_tenant WHERE tenant_id = '{TENANT}';
