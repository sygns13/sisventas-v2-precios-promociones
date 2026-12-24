//! Exportación de los precios propios de una lista.

use std::borrow::Cow;

use rust_decimal::Decimal;
use sqlx::PgPool;
use sv_plataforma::{datos::TxTenant, tenant::TenantId};
use uuid::Uuid;

use super::{items::texto, leer};
use crate::error::Error;

/// Con BOM: sin él, Excel no reconoce las tildes.
const ENCABEZADO: &str = "\u{feff}codigo,producto,unidad,factor,valor,incluye_impuesto\r\n";

type Fila = (String, String, String, Option<Decimal>, Decimal);

/// CSV (RFC 4180) con los precios propios de la lista, por código y factor.
///
/// # Errors
/// [`Error::NoEncontrado`] o los de la base.
pub async fn exportar(pool: &PgPool, tenant: TenantId, lista: Uuid) -> Result<String, Error> {
    let mut tx = TxTenant::iniciar(pool, tenant).await?;
    let l = leer(&mut tx, lista).await?;
    let filas: Vec<Fila> = sqlx::query_as(
        "SELECT coalesce(p.codigo, ''), coalesce(p.nombre, ''), coalesce(u.nombre, ''), u.factor, i.valor
           FROM items_lista i
           LEFT JOIN r_productos p ON p.id = i.producto_id
           LEFT JOIN r_producto_unidades u ON u.id = i.producto_unidad_id
          WHERE i.lista_id = $1 AND i.valor IS NOT NULL
          ORDER BY p.codigo, u.factor, i.id",
    )
    .bind(lista)
    .fetch_all(&mut *tx)
    .await?;
    let mut s = String::from(ENCABEZADO);
    for (codigo, producto, unidad, factor, valor) in filas {
        let fila = [
            celda(&codigo),
            celda(&producto),
            celda(&unidad),
            factor.map(texto).unwrap_or_default().into(),
            texto(valor).into(),
            if l.incluye_impuesto { "true" } else { "false" }.into(),
        ];
        s.push_str(&fila.join(","));
        s.push_str("\r\n");
    }
    Ok(s)
}

/// Texto entre comillas si hace falta. Una hoja de cálculo ejecutaría como
/// fórmula lo que empieza con `= + - @`: va precedido de un apóstrofo.
fn celda(s: &str) -> Cow<'_, str> {
    let formula = s.starts_with(['=', '+', '-', '@', '\t', '\r']);
    let apostrofo = if formula { "'" } else { "" };
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{apostrofo}{}\"", s.replace('"', "\"\"")).into()
    } else if formula {
        format!("'{s}").into()
    } else {
        s.into()
    }
}

#[cfg(test)]
mod pruebas {
    use super::celda;

    #[test]
    fn celdas() {
        for (s, espera) in [
            ("Papel bond", "Papel bond"),
            ("Clavo 2\", caja", "\"Clavo 2\"\", caja\""),
            ("=1+1", "'=1+1"),
            ("-5", "'-5"),
            ("@x,y", "\"'@x,y\""),
            ("a\nb", "\"a\nb\""),
        ] {
            assert_eq!(celda(s), espera);
        }
    }
}
