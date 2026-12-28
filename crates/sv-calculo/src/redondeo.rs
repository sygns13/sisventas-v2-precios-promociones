//! Aritmética decimal con control de desborde y redondeos de ADR-013 punto 5.

use rust_decimal::{Decimal, RoundingStrategy};

use crate::modelo::CodigoError;

pub(crate) type Res<T> = Result<T, CodigoError>;

/// Decimales de los montos.
const MONTO: u32 = 2;
/// Decimales de los precios unitarios.
const UNITARIO: u32 = 6;
/// Decimales del factor que quita el IGV al precio sugerido (art. 56 c, R511).
const FACTOR_SIN_IGV: u32 = 3;

pub(crate) fn mas(a: Decimal, b: Decimal) -> Res<Decimal> {
    a.checked_add(b).ok_or(CodigoError::Desborde)
}

pub(crate) fn menos(a: Decimal, b: Decimal) -> Res<Decimal> {
    a.checked_sub(b).ok_or(CodigoError::Desborde)
}

pub(crate) fn por(a: Decimal, b: Decimal) -> Res<Decimal> {
    a.checked_mul(b).ok_or(CodigoError::Desborde)
}

pub(crate) fn entre(a: Decimal, b: Decimal) -> Res<Decimal> {
    a.checked_div(b).ok_or(CodigoError::Desborde)
}

/// `porcentaje` % de `a`.
pub(crate) fn porcentaje(a: Decimal, porcentaje: Decimal) -> Res<Decimal> {
    entre(por(a, porcentaje)?, Decimal::ONE_HUNDRED)
}

/// Monto: HALF_UP a 2 decimales, siempre con escala 2.
pub(crate) fn monto(a: Decimal) -> Decimal {
    con_escala(a, MONTO, RoundingStrategy::MidpointAwayFromZero)
}

/// Monto truncado a 2 decimales (`TRUNCAR_2`).
pub(crate) fn truncado(a: Decimal) -> Decimal {
    con_escala(a, MONTO, RoundingStrategy::ToZero)
}

/// Precio unitario: HALF_UP a 6 decimales, siempre con escala 6.
pub(crate) fn unitario(a: Decimal) -> Decimal {
    con_escala(a, UNITARIO, RoundingStrategy::MidpointAwayFromZero)
}

/// Factor del ISC sistema 03: HALF_UP a 3 decimales (18 % → 0.847).
pub(crate) fn factor_sin_igv(a: Decimal) -> Decimal {
    con_escala(a, FACTOR_SIN_IGV, RoundingStrategy::MidpointAwayFromZero)
}

fn con_escala(a: Decimal, escala: u32, estrategia: RoundingStrategy) -> Decimal {
    let mut r = a.round_dp_with_strategy(escala, estrategia);
    r.rescale(escala);
    r
}
