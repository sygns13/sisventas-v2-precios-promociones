//! Tipos del subgrafo (`contratos/graphql/precios.graphql`).

use async_graphql::{
    Context, Enum, Error, ID, InputObject, InputValueError, InputValueResult, Object, Scalar,
    ScalarType, SimpleObject, Value,
};
use sv_calculo::CodigoError;
use time::{Date, OffsetDateTime};

use super::{
    cargador,
    cargadores::{ErrorCarga, ListaDe, NombreDe, Precio, PrecioDe, PromocionDe},
    codigo, fallo, interno, uuid, uuid_opcional,
};
use crate::{
    condiciones::Condiciones,
    cotizacion::{Codigo, unitarios},
    listas::{ItemLeido, ListaPrecios, PaginaItems},
    promociones,
    simulador::{self, SimulacionDatos},
};

/// Nombres en `aplicaA`.
const MAX_NOMBRES: usize = 5;

/// Decimal como string, sin ceros a la derecha (ADR-013).
#[derive(Clone, Copy, Debug)]
pub struct Decimal(pub rust_decimal::Decimal);

/// String decimal (ADR-013).
#[Scalar]
impl ScalarType for Decimal {
    fn parse(v: Value) -> InputValueResult<Self> {
        let Value::String(s) = &v else {
            return Err(InputValueError::expected_type(v));
        };
        Ok(Self(s.parse()?))
    }

    fn to_value(&self) -> Value {
        Value::String(self.0.normalize().to_string())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
pub enum RedondeoDerivado {
    #[graphql(name = "TRUNCAR_2")]
    Truncar2,
    #[graphql(name = "HALF_UP_2")]
    HalfUp2,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
pub enum TipoPromocion {
    Volumen,
    Combo,
    Categoria,
    Marca,
    Producto,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
pub enum TipoBeneficio {
    Porcentaje,
    MontoUnitario,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(remote = "promociones::Estado")]
pub enum EstadoPromocion {
    Programada,
    Activa,
    Vencida,
    Pausada,
}

/// Campo que admite nulo y puede fallar. Con `Result<Option<T>>`, async-graphql
/// quita la clave del objeto en vez de dejarla en `null`.
pub type Nulo<T> = Option<async_graphql::Result<T>>;

/// Un valor que la base no admite.
fn desconocido(valor: &str) -> Error {
    fallo(format!("valor desconocido: {valor}"))
}

fn de_carga(_: ErrorCarga) -> Error {
    interno()
}

/// Hay precio, pero no se puede calcular con sus impuestos.
fn de_motor(c: CodigoError) -> Error {
    codigo(
        "No se puede calcular el precio.",
        &Codigo::Motor(c).nombre(),
    )
}

pub struct ProductoUnidad {
    pub id: ID,
}

#[Object]
impl ProductoUnidad {
    async fn id(&self) -> &ID {
        &self.id
    }

    async fn precio(
        &self,
        ctx: &Context<'_>,
        establecimiento_id: Option<ID>,
        lista_id: Option<ID>,
    ) -> Nulo<PrecioVigente> {
        self.leer_precio(ctx, establecimiento_id, lista_id)
            .await
            .transpose()
    }
}

impl ProductoUnidad {
    async fn leer_precio(
        &self,
        ctx: &Context<'_>,
        establecimiento: Option<ID>,
        lista: Option<ID>,
    ) -> async_graphql::Result<Option<PrecioVigente>> {
        let c = cargador(ctx)?;
        let clave = PrecioDe {
            unidad: uuid("id", &self.id)?,
            establecimiento: uuid_opcional("establecimientoId", establecimiento.as_ref())?,
            lista: uuid_opcional("listaId", lista.as_ref())?,
        };
        let r = c.load_one(clave).await.map_err(de_carga)?;
        r.map(|p| p.map(PrecioVigente).map_err(de_motor))
            .transpose()
    }
}

pub struct Producto {
    pub id: ID,
}

#[Object]
impl Producto {
    async fn id(&self) -> &ID {
        &self.id
    }

    async fn promocion_vigente(
        &self,
        ctx: &Context<'_>,
        establecimiento_id: Option<ID>,
    ) -> Nulo<Promocion> {
        self.leer_promocion(ctx, establecimiento_id)
            .await
            .transpose()
    }
}

impl Producto {
    async fn leer_promocion(
        &self,
        ctx: &Context<'_>,
        establecimiento: Option<ID>,
    ) -> async_graphql::Result<Option<Promocion>> {
        let c = cargador(ctx)?;
        let clave = PromocionDe {
            producto: uuid("id", &self.id)?,
            establecimiento: uuid_opcional("establecimientoId", establecimiento.as_ref())?,
        };
        let r = c.load_one(clave).await.map_err(de_carga)?;
        Ok(r.map(Promocion))
    }
}

pub struct PrecioVigente(Precio);

#[Object]
impl PrecioVigente {
    async fn valor_unitario(&self) -> Decimal {
        Decimal(self.0.valor_unitario)
    }

    async fn precio_con_impuesto(&self) -> Decimal {
        Decimal(self.0.precio_con_impuesto)
    }

    async fn lista(&self, ctx: &Context<'_>) -> async_graphql::Result<Lista> {
        let r = cargador(ctx)?.load_one(ListaDe(self.0.lista)).await;
        // Una lista no se borra.
        r.map_err(de_carga)?.map(Lista).ok_or_else(interno)
    }

    async fn derivado(&self) -> bool {
        self.0.derivado
    }
}

pub struct Lista(pub ListaPrecios);

#[Object(name = "ListaPrecios")]
impl Lista {
    async fn id(&self) -> ID {
        self.0.id.into()
    }

    async fn nombre(&self) -> &str {
        &self.0.nombre
    }

    async fn moneda(&self) -> &str {
        &self.0.moneda
    }

    async fn incluye_impuesto(&self) -> bool {
        self.0.incluye_impuesto
    }

    async fn predeterminada(&self) -> bool {
        self.0.predeterminada
    }

    async fn derivar_por_factor(&self) -> bool {
        self.0.derivar_por_factor
    }

    async fn redondeo_derivado(&self) -> async_graphql::Result<RedondeoDerivado> {
        match self.0.redondeo_derivado.as_str() {
            "TRUNCAR_2" => Ok(RedondeoDerivado::Truncar2),
            "HALF_UP_2" => Ok(RedondeoDerivado::HalfUp2),
            otro => Err(desconocido(otro)),
        }
    }

    async fn vigente_desde(&self) -> Date {
        self.0.vigente_desde
    }

    async fn vigente_hasta(&self) -> Option<Date> {
        self.0.vigente_hasta
    }

    async fn establecimiento_ids(&self) -> Vec<ID> {
        self.0
            .establecimiento_ids
            .iter()
            .map(|e| (*e).into())
            .collect()
    }

    async fn activo(&self) -> bool {
        self.0.activo
    }

    async fn version(&self) -> i32 {
        self.0.version
    }
}

pub struct ItemLista {
    item: ItemLeido,
    /// Sin y con impuesto.
    unitarios: Result<(Decimal, Decimal), CodigoError>,
}

#[Object]
impl ItemLista {
    async fn id(&self) -> ID {
        self.item.id.into()
    }

    async fn producto(&self) -> Producto {
        let id = self.item.producto.into();
        Producto { id }
    }

    async fn producto_unidad(&self) -> ProductoUnidad {
        let id = self.item.unidad.into();
        ProductoUnidad { id }
    }

    async fn valor(&self) -> Decimal {
        Decimal(self.item.valor)
    }

    async fn valor_unitario(&self) -> Nulo<Decimal> {
        Some(self.unitarios.map(|u| u.0).map_err(de_motor))
    }

    async fn precio_con_impuesto(&self) -> Nulo<Decimal> {
        Some(self.unitarios.map(|u| u.1).map_err(de_motor))
    }

    async fn version(&self) -> i32 {
        self.item.version
    }
}

#[derive(SimpleObject)]
pub struct ItemListaPagina {
    items: Vec<ItemLista>,
    total: i32,
    pagina: i32,
    tamano: i32,
}

impl ItemListaPagina {
    pub fn nueva(r: PaginaItems, condiciones: &Condiciones, (pagina, tamano): (i32, i32)) -> Self {
        let items = r.items.into_iter().map(|item| {
            let p = item.precio.clone();
            let unitarios = unitarios(condiciones, p.precio, p.fiscal)
                .map(|(valor, precio)| (Decimal(valor), Decimal(precio)));
            ItemLista { item, unitarios }
        });
        Self {
            items: items.collect(),
            total: i32::try_from(r.total).unwrap_or(i32::MAX),
            pagina,
            tamano,
        }
    }
}

pub struct Promocion(pub promociones::Promocion);

#[Object]
impl Promocion {
    async fn id(&self) -> ID {
        self.0.id.into()
    }

    async fn nombre(&self) -> &str {
        &self.0.nombre
    }

    async fn tipo(&self) -> async_graphql::Result<TipoPromocion> {
        Ok(match self.0.tipo.as_str() {
            "VOLUMEN" => TipoPromocion::Volumen,
            "COMBO" => TipoPromocion::Combo,
            "CATEGORIA" => TipoPromocion::Categoria,
            "MARCA" => TipoPromocion::Marca,
            "PRODUCTO" => TipoPromocion::Producto,
            otro => return Err(desconocido(otro)),
        })
    }

    async fn aplica_a(&self, ctx: &Context<'_>) -> async_graphql::Result<String> {
        let ids = self.0.beneficiados();
        let resto = ids.len().saturating_sub(MAX_NOMBRES);
        let claves: Vec<NombreDe> = ids.into_iter().take(MAX_NOMBRES).map(NombreDe).collect();
        let nombres = cargador(ctx)?
            .load_many(claves.iter().copied())
            .await
            .map_err(de_carga)?;
        // En el orden de la regla.
        let mut texto = claves
            .iter()
            .filter_map(|c| nombres.get(c).map(String::as_str))
            .collect::<Vec<_>>()
            .join(", ");
        if resto > 0 {
            texto.push_str(&format!(" y {resto} más"));
        }
        Ok(texto)
    }

    async fn regla(&self) -> async_graphql::Json<&serde_json::Value> {
        async_graphql::Json(&self.0.regla)
    }

    async fn beneficio(&self) -> async_graphql::Result<Beneficio> {
        let b = &self.0.beneficio;
        Ok(Beneficio {
            tipo: match b.tipo.as_str() {
                "PORCENTAJE" => TipoBeneficio::Porcentaje,
                "MONTO_UNITARIO" => TipoBeneficio::MontoUnitario,
                otro => return Err(desconocido(otro)),
            },
            valor: Decimal(b.valor.parse().map_err(|_| desconocido(&b.valor))?),
        })
    }

    async fn vigente_desde(&self) -> OffsetDateTime {
        self.0.vigente_desde
    }

    async fn vigente_hasta(&self) -> OffsetDateTime {
        self.0.vigente_hasta
    }

    async fn todos_establecimientos(&self) -> bool {
        self.0.todos_establecimientos
    }

    async fn establecimiento_ids(&self) -> Vec<ID> {
        self.0
            .establecimiento_ids
            .iter()
            .map(|e| (*e).into())
            .collect()
    }

    async fn estado(&self) -> EstadoPromocion {
        self.0.estado.into()
    }

    async fn version(&self) -> i32 {
        self.0.version
    }
}

#[derive(SimpleObject)]
pub struct Beneficio {
    tipo: TipoBeneficio,
    valor: Decimal,
}

/// Tope del descuento manual de un rol (PRE-R6).
#[derive(Clone, Debug, SimpleObject)]
pub struct TopeDescuento {
    /// Rol de empresa.
    rol: String,
    /// null = sin tope adicional.
    tope_porcentaje: Option<Decimal>,
}

impl From<(&str, Option<rust_decimal::Decimal>)> for TopeDescuento {
    fn from((rol, tope): (&str, Option<rust_decimal::Decimal>)) -> Self {
        Self {
            rol: rol.to_owned(),
            tope_porcentaje: tope.map(Decimal),
        }
    }
}

#[derive(InputObject)]
#[graphql(name = "SimulacionDatos")]
pub struct DatosSimulacion {
    producto_id: ID,
    producto_unidad_id: ID,
    cantidad: Decimal,
    otros_producto_ids: Option<Vec<ID>>,
    establecimiento_id: Option<ID>,
    lista_id: Option<ID>,
    fecha: Option<Date>,
}

impl DatosSimulacion {
    /// Los mismos datos que en el REST.
    pub fn leer(self) -> async_graphql::Result<SimulacionDatos> {
        Ok(SimulacionDatos {
            producto_id: uuid("productoId", &self.producto_id)?,
            producto_unidad_id: uuid("productoUnidadId", &self.producto_unidad_id)?,
            cantidad: self.cantidad.0.to_string(),
            otros_producto_ids: self
                .otros_producto_ids
                .unwrap_or_default()
                .iter()
                .map(|p| uuid("otrosProductoIds", p))
                .collect::<Result<_, _>>()?,
            establecimiento_id: uuid_opcional(
                "establecimientoId",
                self.establecimiento_id.as_ref(),
            )?,
            lista_id: uuid_opcional("listaId", self.lista_id.as_ref())?,
            fecha: self.fecha,
        })
    }
}

#[derive(SimpleObject)]
pub struct Simulacion {
    lista_id: ID,
    incluye_impuesto: bool,
    precio_lista: Decimal,
    cantidad: Decimal,
    importe_lista: Decimal,
    promocion: Option<Promocion>,
    descuento: Decimal,
    subtotal: Decimal,
    isc: Decimal,
    tasa_igv: Decimal,
    igv: Decimal,
    icbper: Decimal,
    total: Decimal,
}

impl From<simulador::Simulacion> for Simulacion {
    fn from(s: simulador::Simulacion) -> Self {
        Self {
            lista_id: s.lista_id.into(),
            incluye_impuesto: s.incluye_impuesto,
            precio_lista: Decimal(s.precio_lista),
            cantidad: Decimal(s.cantidad),
            importe_lista: Decimal(s.importe_lista),
            promocion: s.promocion.map(Promocion),
            descuento: Decimal(s.descuento),
            subtotal: Decimal(s.subtotal),
            isc: Decimal(s.isc),
            tasa_igv: Decimal(s.tasa_igv),
            igv: Decimal(s.igv),
            icbper: Decimal(s.icbper),
            total: Decimal(s.total),
        }
    }
}
