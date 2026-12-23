//! Llamadas gRPC a Catálogo y Organización con la cuenta `svc-precios` (R440).

use std::{fmt, time::Duration};

use sv_plataforma::{
    ErrorCaja,
    auth::{ConfigServicio, FuenteToken},
    config::Entorno,
};
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

use crate::{
    config::cuenta_de_servicio,
    proto::{
        catalogo::{self, catalogo_service_client::CatalogoServiceClient},
        organizacion::{self, organizacion_service_client::OrganizacionServiceClient},
    },
};

/// Clientes de los servicios que alimentan las réplicas.
pub struct Remotos {
    catalogo: Channel,
    organizacion: Channel,
    token: FuenteToken,
}

/// Eventos que encoló cada servicio.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Encolados {
    /// `CatalogoSnapshot`: uno por página.
    pub catalogo: i32,
    /// `OrganizacionSnapshot`: uno por empresa.
    pub organizacion: i32,
}

impl fmt::Display for Encolados {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "snapshots encolados: organizacion={} catalogo={}",
            self.organizacion, self.catalogo
        )
    }
}

impl Remotos {
    /// Lee `SV_CATALOGO_URL`, `SV_ORGANIZACION_URL`, `SV_GRPC_LIMITE` y la
    /// cuenta de servicio.
    ///
    /// # Errors
    /// Faltan variables o son inválidas.
    pub fn desde_entorno() -> Result<Self, ErrorCaja> {
        let mut e = Entorno::nuevo("SV");
        let catalogo = e.requerida("CATALOGO_URL");
        let organizacion = e.requerida("ORGANIZACION_URL");
        let limite = e.duracion("GRPC_LIMITE", Duration::from_secs(30));
        e.terminar()?;
        Self::nuevos(&catalogo, &organizacion, limite, cuenta_de_servicio()?)
    }

    /// Clientes con sus URL (`http://servicio:9090`). Conectan en la primera
    /// llamada; `limite` acota cada una.
    ///
    /// # Errors
    /// URL inválida.
    pub fn nuevos(
        catalogo: &str,
        organizacion: &str,
        limite: Duration,
        cuenta: ConfigServicio,
    ) -> Result<Self, ErrorCaja> {
        let canal = |url: &str| -> Result<Channel, tonic::transport::Error> {
            Ok(Endpoint::from_shared(url.to_owned())?
                .connect_timeout(Duration::from_secs(5))
                .timeout(limite)
                .connect_lazy())
        };
        Ok(Self {
            catalogo: canal(catalogo)?,
            organizacion: canal(organizacion)?,
            token: FuenteToken::nueva(cuenta)?,
        })
    }

    /// Pide los snapshots de esas empresas. Llegan por eventos; repetirlo no
    /// cambia el resultado.
    ///
    /// # Errors
    /// Sin token, o el servicio no responde o rechaza el pedido.
    pub async fn solicitar_snapshots(&self, tenants: &[Uuid]) -> Result<Encolados, ErrorCaja> {
        let tenant_ids: Vec<String> = tenants.iter().map(Uuid::to_string).collect();
        let p = self
            .token
            .peticion(organizacion::SolicitarSnapshotsRequest {
                tenant_ids: tenant_ids.clone(),
            })
            .await?;
        let organizacion = OrganizacionServiceClient::new(self.organizacion.clone())
            .solicitar_snapshots(p)
            .await
            .map_err(|e| format!("Organización: {e}"))?
            .into_inner()
            .eventos_encolados;
        let p = self
            .token
            .peticion(catalogo::SolicitarSnapshotsRequest { tenant_ids })
            .await?;
        let catalogo = CatalogoServiceClient::new(self.catalogo.clone())
            .solicitar_snapshots(p)
            .await
            .map_err(|e| format!("Catálogo: {e}"))?
            .into_inner()
            .eventos_encolados;
        Ok(Encolados {
            catalogo,
            organizacion,
        })
    }
}

/// Lee `-tenant <uuid>...`. Exige al menos uno: pedir todos necesita
/// `snapshots-todos`, que `svc-precios` no tiene.
///
/// # Errors
/// Argumento desconocido, UUID inválido o ninguno.
pub fn leer_tenants(args: &[String]) -> Result<Vec<Uuid>, ErrorCaja> {
    let mut tenants = Vec::new();
    let mut args = args.iter();
    while let Some(a) = args.next() {
        if a != "-tenant" {
            return Err(format!("argumento desconocido: {a}").into());
        }
        let v = args.next().ok_or("falta el UUID de -tenant")?;
        match Uuid::parse_str(v) {
            Ok(t) if !t.is_nil() => tenants.push(t),
            _ => return Err(format!("-tenant {v}: no es un UUID válido").into()),
        }
    }
    if tenants.is_empty() {
        return Err("uso: precios replicas -tenant <uuid>...".into());
    }
    Ok(tenants)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pruebas {
    use super::*;

    #[test]
    fn argumentos() {
        let leer = |s: &str| leer_tenants(&s.split(' ').map(str::to_owned).collect::<Vec<_>>());
        let id = "0193a1c0-0000-7000-8000-00000000000a";
        assert_eq!(
            leer(&format!("-tenant {id} -tenant {id}")).unwrap().len(),
            2
        );
        for mal in [
            "",
            "-tenant",
            "-tenant x",
            "-todos",
            "-tenant 00000000-0000-0000-0000-000000000000",
        ] {
            assert!(leer(mal).is_err(), "{mal}");
        }
        assert!(leer_tenants(&[]).is_err());
    }
}
