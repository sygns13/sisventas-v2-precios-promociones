-- Empresa sintética de {TENANT} para medir Cotizar (PRE-NF1): 10 000 productos con
-- precio y 5 promociones activas, una por tipo. La usan `task rendimiento` y
-- `task carga`, que la borra al terminar (carga/borrar.sql).
INSERT INTO r_tenant (tenant_id, promociones_on, version) VALUES ('{TENANT}', true, 1);
INSERT INTO r_tasas (tenant_id, id, codigo_tributo, nombre, porcentaje, vigente_desde, predeterminada, version)
VALUES ('{TENANT}', gen_random_uuid(), 'IGV', 'IGV 18 %', 18, '2020-01-01', true, 1);
INSERT INTO listas_precios (id, tenant_id, nombre, incluye_impuesto, predeterminada, derivar_por_factor, vigente_desde)
VALUES (gen_random_uuid(), '{TENANT}', 'General', true, true, true, '2020-01-01');

-- Producto n: 00000000-0000-7000-800a-<n en hexadecimal>; su unidad, 800b; categoría, 800c; marca, 800d.
INSERT INTO r_productos (tenant_id, id, codigo, nombre, categoria_id, marca_id, afectacion_igv, isc, icbper, activo, version)
SELECT '{TENANT}', ('00000000-0000-7000-800a-' || h)::uuid, 'C' || n, 'Producto ' || n,
       ('00000000-0000-7000-800c-' || c)::uuid, ('00000000-0000-7000-800d-' || m)::uuid,
       CASE WHEN n % 7 = 0 THEN '20' ELSE '10' END,
       CASE n % 10 WHEN 1 THEN '{"sistema": "01", "tasa": "10"}'::jsonb
                   WHEN 6 THEN '{"sistema": "03", "tasa": "10", "precioSugerido": "12.00"}'::jsonb END,
       n % 10 = 2, true, 1
  FROM (SELECT n, lpad(to_hex(n), 12, '0') AS h, lpad(to_hex(n % 80 + 1), 12, '0') AS c,
               lpad(to_hex(n % 120 + 1), 12, '0') AS m
          FROM generate_series(1, 10000) AS n) AS p;
INSERT INTO r_producto_unidades (tenant_id, id, producto_id, nombre, abreviatura, factor, es_base, activo)
SELECT '{TENANT}', ('00000000-0000-7000-800b-' || right(id::text, 12))::uuid, id, 'Unidad', 'u', 1, true, true
  FROM r_productos WHERE tenant_id = '{TENANT}';
INSERT INTO items_lista (id, tenant_id, lista_id, producto_id, producto_unidad_id, valor)
SELECT gen_random_uuid(), '{TENANT}', l.id, u.producto_id, u.id, 10 + row_number() OVER (ORDER BY u.id) / 100.0
  FROM r_producto_unidades u JOIN listas_precios l USING (tenant_id) WHERE u.tenant_id = '{TENANT}';

-- `publicada`: ya anunciadas, así el job de vigencias no publica eventos de una empresa que no existe.
INSERT INTO promociones (id, tenant_id, nombre, tipo, regla, beneficio_tipo, beneficio_valor, vigente_desde, vigente_hasta, publicada)
SELECT gen_random_uuid(), '{TENANT}', tipo, tipo, regla::jsonb, 'PORCENTAJE', valor, '2020-01-01', '2100-01-01', true
  FROM (VALUES
    ('VOLUMEN', '{"productoId": "00000000-0000-7000-800a-000000000003", "cantidadMinimaBase": "2"}', 5),
    ('COMBO', '{"productoBeneficiadoId": "00000000-0000-7000-800a-000000000004", "requiereProductos": ["00000000-0000-7000-800a-000000000005"], "requiereTodos": true}', 6),
    ('CATEGORIA', '{"categoriaIds": ["00000000-0000-7000-800c-000000000009"]}', 7),
    ('MARCA', '{"marcaIds": ["00000000-0000-7000-800d-00000000000b"]}', 8),
    ('PRODUCTO', '{"productoIds": ["00000000-0000-7000-800a-00000000000c", "00000000-0000-7000-800a-00000000000d"]}', 9)
  ) AS p (tipo, regla, valor);
