//! Casos dorados de `contratos/fixtures/calculo` convertidos en datos de la base
//! y peticiones gRPC. Cada caso es una empresa: sus tasas, listas, promociones y
//! tope no se mezclan.

use std::{collections::BTreeMap, fs};

use precios::proto::precios::{
    CalcularImpuestosRequest, CalcularImpuestosResponse, CotizarRequest, CotizarResponse,
    DescuentoManual, LineaCalculada, LineaCosto, LineaEntrada, Totales, descuento_manual::Valor,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use sv_plataforma::datos::TxTenant;
use uuid::Uuid;

use super::{app::tenant, contratos};

/// Líneas que no se pueden reproducir por gRPC, con el motivo.
pub const EXCLUIDAS: [(&str, &str, &str); 2] = [
    (
        "errores-por-linea",
        "8",
        "cantidad 0: el contrato la rechaza antes, con INVALID_ARGUMENT",
    ),
    (
        "errores-por-linea",
        "9",
        "sin monto de ICBPER: es un dato nacional y desde 2019 siempre hay uno",
    ),
];

/// Un caso listo para pedir. Las peticiones van en el JSON de protobuf: las usan
/// el cliente de Rust y el de Go.
pub struct Caso {
    pub nombre: String,
    pub cotizar: Value,
    /// El mismo cálculo como compra, si no depende de listas ni promociones.
    pub impuestos: Option<Value>,
    /// El del fixture, con los ids de la base.
    pub esperado: Value,
}

/// Ids de la base para los nombres del fixture.
#[derive(Default)]
struct Ids(BTreeMap<String, Uuid>);

impl Ids {
    fn de(&mut self, clase: &str, nombre: &Value) -> Uuid {
        *self
            .0
            .entry(format!("{clase}/{}", nombre.as_str().unwrap()))
            .or_insert_with(Uuid::now_v7)
    }

    fn todos(&mut self, clase: &str, nombres: &Value) -> Vec<Uuid> {
        let n = nombres.as_array().unwrap();
        n.iter().map(|n| self.de(clase, n)).collect()
    }
}

/// Carga todos los casos con el rol de la aplicación.
pub async fn cargar(pool: &PgPool) -> Vec<Caso> {
    let mut rutas: Vec<_> = fs::read_dir(contratos().join("fixtures/calculo"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    rutas.sort();
    let mut casos = vec![];
    for r in rutas {
        casos.push(
            caso(
                pool,
                &serde_json::from_str(&fs::read_to_string(r).unwrap()).unwrap(),
            )
            .await,
        );
    }
    casos
}

async fn caso(pool: &PgPool, f: &Value) -> Caso {
    let nombre = f["nombre"].as_str().unwrap().to_owned();
    let mut entrada = f["entrada"].clone();
    let mut esperado = f["esperado"].clone();
    let excluida = |l: &Value| {
        EXCLUIDAS
            .iter()
            .any(|(n, id, _)| *n == nombre && l["lineaId"] == *id)
    };
    entrada["lineas"]
        .as_array_mut()
        .unwrap()
        .retain(|l| !excluida(l));
    if let Some(e) = esperado.get_mut("errores").and_then(Value::as_array_mut) {
        e.retain(|l| !excluida(l));
    }

    let (t, local) = (Uuid::now_v7(), Uuid::now_v7());
    let mut ids = Ids::default();
    let mut tx = TxTenant::iniciar(pool, tenant(t)).await.unwrap();
    sembrar_empresa(&mut tx, t, &entrada, &mut ids).await;
    sembrar_listas(&mut tx, t, local, &entrada, &mut ids).await;
    let mut lineas = vec![];
    for l in entrada["lineas"].as_array().unwrap() {
        lineas.push(sembrar_linea(&mut tx, t, l, &mut ids).await);
    }
    tx.confirmar().await.unwrap();

    for l in lineas_mut(&mut esperado) {
        l["listaId"] = json!(ids.de("lista", &l["listaId"]));
        if l["promocionId"].is_string() {
            l["promocionId"] = json!(ids.de("promocion", &l["promocionId"]));
        }
    }
    let rol = match entrada["topeDescuentoPorcentaje"].as_str() {
        None => "empresa-admin",
        Some("10") => "vendedor",
        Some(t) => panic!("{nombre}: ningún rol tiene tope {t}"),
    };
    Caso {
        impuestos: compra(&entrada, &lineas).map(|(incluye, costos)| {
            json!({"tenantId": t, "fecha": entrada["fecha"], "incluyeImpuesto": incluye, "lineas": costos})
        }),
        cotizar: json!({
            "tenantId": t, "establecimientoId": local, "fecha": entrada["fecha"], "rolesUsuario": [rol],
            "lineas": lineas,
        }),
        nombre,
        esperado,
    }
}

async fn sembrar_empresa(tx: &mut TxTenant, t: Uuid, entrada: &Value, ids: &mut Ids) {
    sqlx::query("INSERT INTO r_tenant VALUES ($1, true, 1)")
        .bind(t)
        .execute(&mut **tx)
        .await
        .unwrap();
    sqlx::query(
        r#"INSERT INTO r_tasas (tenant_id, id, codigo_tributo, nombre, porcentaje, vigente_desde, vigente_hasta,
                                predeterminada, version)
           SELECT $1, gen_random_uuid(), x."codigoTributo", x.nombre, x.porcentaje, x."vigenteDesde",
                  x."vigenteHasta", x.predeterminada, x.version
             FROM jsonb_to_recordset($2) AS x("codigoTributo" text, nombre text, porcentaje numeric,
                  "vigenteDesde" date, "vigenteHasta" date, predeterminada boolean, version integer)"#,
    )
    .bind(t)
    .bind(&entrada["tasas"])
    .execute(&mut **tx)
    .await
    .unwrap();
    // El id decide los empates: los de la base van en el orden de los del fixture.
    let mut promociones: Vec<&Value> = entrada["promociones"].as_array().unwrap().iter().collect();
    promociones.sort_by_key(|p| p["id"].as_str().unwrap());
    for p in promociones {
        let r = &p["regla"];
        let regla = match p["tipo"].as_str().unwrap() {
            "VOLUMEN" => json!({"productoId": ids.de("producto", &r["productoId"]),
                                "cantidadMinimaBase": r["cantidadMinimaBase"]}),
            "COMBO" => {
                json!({"productoBeneficiadoId": ids.de("producto", &r["productoBeneficiadoId"]),
                              "requiereProductos": ids.todos("producto", &r["requiereProductos"]),
                              "requiereTodos": r["requiereTodos"]})
            }
            "CATEGORIA" => json!({"categoriaIds": ids.todos("categoria", &r["categoriaIds"])}),
            "MARCA" => json!({"marcaIds": ids.todos("marca", &r["marcaIds"])}),
            "PRODUCTO" => json!({"productoIds": ids.todos("producto", &r["productoIds"])}),
            otro => panic!("{otro}"),
        };
        sqlx::query(
            "INSERT INTO promociones (id, tenant_id, nombre, tipo, regla, beneficio_tipo, beneficio_valor,
                    vigente_desde, vigente_hasta, version)
             VALUES ($1, $2, 'P', $3, $4, $5, $6::numeric, '2020-01-01',
                     ($7::date + 1)::timestamp AT TIME ZONE 'America/Lima', $8)",
        )
        .bind(ids.de("promocion", &p["id"]))
        .bind(t)
        .bind(p["tipo"].as_str())
        .bind(regla)
        .bind(p["beneficio"]["tipo"].as_str())
        .bind(p["beneficio"]["valor"].as_str())
        .bind(p["vigenteHasta"].as_str())
        .bind(i32::try_from(p["version"].as_i64().unwrap()).unwrap())
        .execute(&mut **tx)
        .await
        .unwrap();
    }
}

/// La primera es la predeterminada y la otra, la del establecimiento.
async fn sembrar_listas(tx: &mut TxTenant, t: Uuid, local: Uuid, entrada: &Value, ids: &mut Ids) {
    let mut listas: BTreeMap<&str, &Value> = BTreeMap::new();
    for l in entrada["lineas"].as_array().unwrap() {
        let p = &l["precio"];
        let previa = listas.entry(p["listaId"].as_str().unwrap()).or_insert(p);
        if p["derivado"].is_object() {
            *previa = p;
        }
    }
    assert!(listas.len() <= 2, "{listas:?}");
    for (n, (nombre, p)) in listas.into_iter().enumerate() {
        let id = ids.de("lista", &p["listaId"]);
        sqlx::query(
            "INSERT INTO listas_precios (id, tenant_id, nombre, incluye_impuesto, predeterminada,
                    derivar_por_factor, redondeo_derivado, vigente_desde, version)
             VALUES ($1, $2, $3, $4, $5, $6, $7, '2020-01-01', $8)",
        )
        .bind(id)
        .bind(t)
        .bind(nombre)
        .bind(p["incluyeImpuesto"].as_bool())
        .bind(n == 0)
        .bind(p["derivado"].is_object())
        .bind(p["derivado"]["redondeo"].as_str().unwrap_or("TRUNCAR_2"))
        .bind(i32::try_from(p["listaVersion"].as_i64().unwrap()).unwrap())
        .execute(&mut **tx)
        .await
        .unwrap();
        if n == 1 {
            sqlx::query("INSERT INTO lista_establecimientos VALUES ($1, $2, $3)")
                .bind(t)
                .bind(id)
                .bind(local)
                .execute(&mut **tx)
                .await
                .unwrap();
        }
    }
}

/// Producto, una unidad propia de la línea y su precio. Devuelve la línea de
/// `Cotizar`.
async fn sembrar_linea(tx: &mut TxTenant, t: Uuid, l: &Value, ids: &mut Ids) -> Value {
    let producto = ids.de("producto", &l["productoId"]);
    let mut opcional = |clase: &str, v: &Value| v.is_string().then(|| ids.de(clase, v));
    let categoria = opcional("categoria", &l["categoriaId"]).unwrap_or_else(Uuid::now_v7);
    let marca = opcional("marca", &l["marcaId"]);
    sqlx::query(
        "INSERT INTO r_productos VALUES ($1, $2, $2::text, 'P', $3, $4, $5, $6, $7, $8, true, 1)
         ON CONFLICT DO NOTHING",
    )
    .bind(t)
    .bind(producto)
    .bind(categoria)
    .bind(marca)
    .bind(l["afectacionIgv"].as_str())
    .bind(l["codigoTasa"].as_str())
    .bind(l["isc"].is_object().then_some(&l["isc"]))
    .bind(l["icbper"] == true)
    .execute(&mut **tx)
    .await
    .unwrap();
    let lista = ids.de("lista", &l["precio"]["listaId"]);
    let unidad = Uuid::now_v7();
    for (id, factor, base, valor) in [
        (unidad, &l["factor"], false, &l["precio"]["valor"]),
        (
            Uuid::now_v7(),
            &json!("1"),
            true,
            &l["precio"]["derivado"]["valorBase"],
        ),
    ] {
        if base && valor.is_null() {
            continue;
        }
        sqlx::query(
            "INSERT INTO r_producto_unidades VALUES ($1, $2, $3, 'U', 'U', $4::numeric, $5, true)",
        )
        .bind(t)
        .bind(id)
        .bind(producto)
        .bind(factor.as_str())
        .bind(base)
        .execute(&mut **tx)
        .await
        .unwrap();
        if let Some(v) = valor.as_str() {
            sqlx::query(
                "INSERT INTO items_lista (id, tenant_id, lista_id, producto_id, producto_unidad_id, valor)
                 VALUES (gen_random_uuid(), $1, $2, $3, $4, $5::numeric)",
            )
            .bind(t)
            .bind(lista)
            .bind(producto)
            .bind(id)
            .bind(v)
            .execute(&mut **tx)
            .await
            .unwrap();
        }
    }
    let mut r = json!({"lineaId": l["lineaId"], "productoId": producto, "productoUnidadId": unidad,
                       "cantidad": l["cantidad"]});
    if let Some(d) = l.get("descuentoManual").filter(|d| d.is_object()) {
        let campo = d["tipo"].as_str().unwrap().to_lowercase();
        r["descuento"] = json!({campo: d["valor"]});
    }
    if let Some(p) = l.get("precioManual").filter(|p| p.is_string()) {
        r["precioManual"] = p.clone();
    }
    r
}

/// Las mismas líneas con el precio como costo. `None` si el resultado depende de
/// algo que una compra no tiene, o si mezcla las dos bases.
fn compra(entrada: &Value, lineas: &[Value]) -> Option<(bool, Vec<Value>)> {
    let propias = entrada["lineas"].as_array().unwrap();
    let incluye = &propias[0]["precio"]["incluyeImpuesto"];
    let sirve = entrada["promociones"].as_array().unwrap().is_empty()
        && entrada["topeDescuentoPorcentaje"].is_null()
        && propias.iter().all(|l| {
            l["precio"]["valor"].is_string()
                && l["precio"]["incluyeImpuesto"] == *incluye
                && !l["precioManual"].is_string()
        });
    sirve.then(|| {
        let costos = propias.iter().zip(lineas).map(|(l, r)| {
            let mut r = r.clone();
            r["costoUnitario"] = l["precio"]["valor"].clone();
            r
        });
        (incluye.as_bool().unwrap(), costos.collect())
    })
}

impl Caso {
    /// Lo esperado de `CalcularImpuestos`: lo mismo, sin lista.
    pub fn esperado_de_compra(&self) -> Value {
        let mut e = self.esperado.clone();
        for l in lineas_mut(&mut e) {
            l["listaId"] = "".into();
            l["listaVersion"] = 0.into();
        }
        e
    }
}

/// Ninguna si lo esperado es un rechazo.
fn lineas_mut(esperado: &mut Value) -> impl Iterator<Item = &mut Value> {
    let lineas = esperado.get_mut("lineas").and_then(Value::as_array_mut);
    lineas.into_iter().flatten()
}

fn texto(v: &Value) -> String {
    v.as_str().unwrap_or_default().to_owned()
}

fn descuento(l: &Value) -> Option<DescuentoManual> {
    let d = l.get("descuento")?;
    let valor = match d["monto"].as_str() {
        Some(v) => Valor::Monto(v.into()),
        None => Valor::Porcentaje(texto(&d["porcentaje"])),
    };
    Some(DescuentoManual { valor: Some(valor) })
}

pub fn a_cotizar(v: &Value) -> CotizarRequest {
    CotizarRequest {
        tenant_id: texto(&v["tenantId"]),
        establecimiento_id: texto(&v["establecimientoId"]),
        fecha: texto(&v["fecha"]),
        roles_usuario: v["rolesUsuario"]
            .as_array()
            .unwrap()
            .iter()
            .map(texto)
            .collect(),
        lineas: v["lineas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| LineaEntrada {
                linea_id: texto(&l["lineaId"]),
                producto_id: texto(&l["productoId"]),
                producto_unidad_id: texto(&l["productoUnidadId"]),
                cantidad: texto(&l["cantidad"]),
                descuento: descuento(l),
                precio_manual: texto(&l["precioManual"]),
            })
            .collect(),
        ..Default::default()
    }
}

pub fn a_impuestos(v: &Value) -> CalcularImpuestosRequest {
    CalcularImpuestosRequest {
        tenant_id: texto(&v["tenantId"]),
        fecha: texto(&v["fecha"]),
        incluye_impuesto: v["incluyeImpuesto"] == true,
        lineas: v["lineas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| LineaCosto {
                linea_id: texto(&l["lineaId"]),
                producto_id: texto(&l["productoId"]),
                producto_unidad_id: texto(&l["productoUnidadId"]),
                cantidad: texto(&l["cantidad"]),
                costo_unitario: texto(&l["costoUnitario"]),
                descuento: descuento(l),
            })
            .collect(),
    }
}

pub fn de_cotizar(r: &CotizarResponse) -> Value {
    assert!(r.advertencias.is_empty());
    resultado(&r.lineas, r.totales.as_ref())
}

pub fn de_impuestos(r: &CalcularImpuestosResponse) -> Value {
    resultado(&r.lineas, r.totales.as_ref())
}

/// La respuesta con la forma de `esperado`.
fn resultado(lineas: &[LineaCalculada], t: Option<&Totales>) -> Value {
    let t = t.unwrap();
    let lineas: Vec<Value> = lineas
        .iter()
        .map(|l| {
            let promocion = (!l.promocion_id.is_empty()).then_some(&l.promocion_id);
            let tasa = (!l.codigo_tasa.is_empty()).then_some(&l.codigo_tasa);
            json!({
                "lineaId": l.linea_id, "valorUnitario": l.valor_unitario, "precioUnitario": l.precio_unitario,
                "descuento": l.descuento, "origenDescuento": l.origen_descuento, "promocionId": promocion,
                "promocionVersion": promocion.map(|_| l.promocion_version), "baseImponible": l.base_imponible,
                "afectacionIgv": l.afectacion_igv, "codigoTasa": tasa,
                "tasaVersion": tasa.map(|_| l.tasa_version), "tasaIgv": l.tasa_igv, "igv": l.igv, "isc": l.isc,
                "baseIsc": l.base_isc,
                "sistemaIsc": (!l.sistema_isc.is_empty()).then_some(&l.sistema_isc),
                "tasaIsc": (!l.tasa_isc.is_empty()).then_some(&l.tasa_isc),
                "icbper": l.icbper, "total": l.total, "listaId": l.lista_id, "listaVersion": l.lista_version,
                "precioManual": l.precio_manual,
            })
        })
        .collect();
    json!({"lineas": lineas, "totales": {
        "gravado": t.gravado, "exonerado": t.exonerado, "inafecto": t.inafecto, "afectoIsc": t.afecto_isc,
        "igv": t.igv, "isc": t.isc, "icbper": t.icbper, "descuentos": t.descuentos, "total": t.total,
    }})
}
