//! Motor puro de cálculo de importes, descuentos e impuestos (ADR-013).
//!
//! Sin E/S y determinista (PRE-NF2): recibe los datos ya cargados y devuelve
//! las líneas y los totales, o un código de error por línea. Las reglas están
//! en `.specs/06-precios-promociones/design.md` §4 y las fijan los casos
//! dorados de `contratos/fixtures/calculo`.
//!
//! El servicio, y no el motor, resuelve qué lista rige (H-PRE-01), qué
//! promociones están activas para el establecimiento (H-PRE-02) y qué permisos
//! tiene el usuario (H-PRE-04).

mod modelo;
mod motor;
mod promociones;
mod redondeo;

pub use modelo::{
    AfectacionIgv, Beneficio, CodigoError, Contexto, DescuentoManual, Documento, ErrorLinea, Isc,
    Linea, LineaCalculada, OrigenDescuento, PrecioDerivado, PrecioLista, Promocion, Rechazo,
    RedondeoDerivado, Regla, SistemaIsc, Tasa, Totales,
};
pub use motor::calcular;
pub use promociones::{Destino, la_mayor, que_alcanzan};
