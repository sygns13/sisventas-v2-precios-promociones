module github.com/sygns13/sisventas-v2-precios-promociones/e2e

go 1.26.0

// libs-go se toma del directorio hermano, como en los servicios Go.
replace github.com/sygns13/sisventas-v2-libs-go => ../../libs-go

require (
	github.com/google/uuid v1.6.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/sygns13/sisventas-v2-libs-go v0.0.0-00010101000000-000000000000
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	golang.org/x/text v0.44.0 // indirect
)
