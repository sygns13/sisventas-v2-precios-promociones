-- ISC sistema 03 (06-precios-promociones T11; R517): `r_productos.isc` lleva ahora `precioSugerido`.
-- Los productos replicados antes lo perdieron, y un snapshot con la misma versión no los reemplaza: con la
-- versión en 0, el siguiente (`precios replicas -tenant <uuid>...`) los completa. Hasta entonces se rechazan
-- con SIN_PRECIO_SUGERIDO. RLS está forzada también para el owner, que sin empresa fijada no ve ninguna fila:
-- se quita FORCE solo dentro de esta transacción.
ALTER TABLE r_productos NO FORCE ROW LEVEL SECURITY;
UPDATE r_productos SET version = 0 WHERE isc ->> 'sistema' = '03';
ALTER TABLE r_productos FORCE ROW LEVEL SECURITY;
COMMENT ON COLUMN r_productos.isc IS '{"sistema", "tasa" | "monto", "precioSugerido"?}; null = no afecto';
