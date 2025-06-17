use crate::actors::restaurante::AceptarPago;
use crate::actors::restaurante::RechazarPago;
use crate::common::signal_messages::StartActor;
use crate::common::signal_messages::StopActor;
use crate::wrappers::cluster_sender::ClusterSender;
use actix::ActorContext;
use actix::ActorFutureExt;
use actix::AsyncContext;
use actix::ResponseActFuture;
use actix::WrapFuture;
use actix::{Actor, Context, Handler, Message};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::time::Duration;
use tokio::time::sleep;

#[cfg(not(feature = "test-utils"))]
pub const DELAY_COMMIT: u64 = 2;

#[cfg(feature = "test-utils")]
pub const DELAY_COMMIT: u64 = 0;

#[cfg(not(feature = "test-utils"))]
pub const DELAY_SOLICITUD: u64 = 3;

#[cfg(feature = "test-utils")]
pub const DELAY_SOLICITUD: u64 = 0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoDelPago {
    Preparado,
    Confirmado,
    Abortado,
}

#[derive(Debug, Clone, Eq, Hash, PartialEq)]
pub struct SolicitudDePago {
    pub restaurante: String,
    pub comensal: String,
    pub timestamp: u64,
}

impl SolicitudDePago {
    pub fn new(restaurante: String, comensal: String, timestamp: u64) -> Self {
        SolicitudDePago {
            restaurante,
            comensal,
            timestamp,
        }
    }
}

/// Representa un gateway de pagos dentro del sistema
///
/// Se encarga de autorizar o rechazar pagos al momento de realizar un pedido
/// y confirmar o abortar el cobro efectivo al momento de la entrega del pedido
///
/// El gateway lleva un registro de todas las solicitudes y su estado.
pub struct GatewayDePago {
    /// Dirección del gateway
    _address: String,

    /// Solicitudes de pago y su estado actual.
    cuentas: HashMap<SolicitudDePago, EstadoDelPago>,

    /// Cola de solicitudes de pago pendientes
    solicitudes_de_pago: Vec<SolicitudDePago>,

    /// Canal para acceder al registro de restaurantes
    _registros_restaurantes: ClusterSender,

    /// Canal para enviar mensajes a los comensales
    _sender_by_ip: ClusterSender,

    /// Probabilidad de pago exitoso
    probabilidad_exito_pago: f64,
}

impl GatewayDePago {
    pub fn new(
        address: String,
        registros_restaurantes: ClusterSender,
        sender_by_ip: ClusterSender,
        probabilidad_exito_pago: f64,
    ) -> Self {
        GatewayDePago {
            _address: address,
            cuentas: HashMap::new(),
            solicitudes_de_pago: Vec::new(),
            _registros_restaurantes: registros_restaurantes,
            _sender_by_ip: sender_by_ip,
            probabilidad_exito_pago,
        }
    }

    pub fn pago_habilitado(&self) -> bool {
        let mut rng = rand::thread_rng();
        rng.gen_bool(self.probabilidad_exito_pago)
    }

    pub fn manejar_solicitud(&mut self, solicitud: SolicitudDePago) {
        if self.pago_habilitado() {
            self.cuentas
                .insert(solicitud.clone(), EstadoDelPago::Preparado);
            self._sender_by_ip.do_send_to(
                &solicitud.restaurante,
                &AceptarPago {
                    comensal: solicitud.comensal,
                },
            );
        } else {
            self._sender_by_ip.do_send_to(
                &solicitud.restaurante,
                &RechazarPago {
                    comensal: solicitud.comensal,
                },
            );
        }
    }
}

impl Actor for GatewayDePago {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {}
}

#[derive(Serialize, Deserialize)]
pub struct SolicitarPago {
    pub restaurante: String,
    pub comensal: String,
    pub timestamp: u64,
}

impl Message for SolicitarPago {
    type Result = ();
}
impl Handler<SolicitarPago> for GatewayDePago {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: SolicitarPago, ctx: &mut Context<Self>) -> Self::Result {
        let solicitud = SolicitudDePago::new(msg.restaurante, msg.comensal, msg.timestamp);
        let ya_existe = self.cuentas.contains_key(&solicitud);
        let addr = ctx.address();

        let debe_procesar = !ya_existe && self.solicitudes_de_pago.is_empty();

        if !ya_existe {
            println!("[GatewayDePago] Solicitud de pago tomada {:?}", solicitud);
            self.solicitudes_de_pago.push(solicitud.clone());
        } else {
            println!(
                "[GatewayDePago] La solicitud {:?} ya existe en el HashMap",
                solicitud
            );
        }

        Box::pin(
            async move {
                sleep(Duration::from_secs(DELAY_SOLICITUD)).await;
                debe_procesar
            }
            .into_actor(self)
            .map(move |debe_procesar, _actor, _ctx| {
                if debe_procesar {
                    let _ = addr.try_send(ProcesarPago {});
                }
            }),
        )
    }
}

#[derive(Serialize, Deserialize)]
pub struct ProcesarPago {}

impl Message for ProcesarPago {
    type Result = ();
}
impl Handler<ProcesarPago> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, _msg: ProcesarPago, ctx: &mut Context<Self>) {
        while let Some(solicitud) = self.solicitudes_de_pago.pop() {
            self.manejar_solicitud(solicitud);
        }
        if !self.solicitudes_de_pago.is_empty() {
            ctx.address().try_send(ProcesarPago {}).unwrap();
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct Commit {
    pub restaurante: String,
    pub comensal: String,
    pub timestamp: u64,
}

impl Message for Commit {
    type Result = ();
}
impl Handler<Commit> for GatewayDePago {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: Commit, _ctx: &mut Context<Self>) -> Self::Result {
        let solicitud = SolicitudDePago::new(msg.restaurante, msg.comensal, msg.timestamp);

        Box::pin(
            async move {
                sleep(Duration::from_secs(DELAY_COMMIT)).await;
                solicitud
            }
            .into_actor(self)
            .map(|solicitud, actor, _ctx| {
                if let Some(estado) = actor.cuentas.get_mut(&solicitud) {
                    *estado = EstadoDelPago::Confirmado;
                    println!(
                        "[GatewayDePago] La solicitud {:?} fue confirmada",
                        solicitud
                    );
                } else {
                    println!(
                        "[GatewayDePago] La solicitud {:?} no existe en el Log",
                        solicitud
                    );
                }
            }),
        )
    }
}

#[derive(Serialize, Deserialize)]
pub struct Deny {
    pub restaurante: String,
    pub comensal: String,
    pub timestamp: u64,
}

impl Message for Deny {
    type Result = ();
}
impl Handler<Deny> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: Deny, _ctx: &mut Context<Self>) {
        let solicitud = SolicitudDePago::new(msg.restaurante, msg.comensal, msg.timestamp);
        if let Some(estado) = self.cuentas.get_mut(&solicitud) {
            *estado = EstadoDelPago::Abortado;
            println!("[GatewayDePago] La solicitud {:?} fue abortada", solicitud);
        } else {
            println!(
                "[GatewayDePago] La solicitud {:?} no existe en el Log",
                solicitud
            );
        }
    }
}

impl Handler<StartActor> for GatewayDePago {
    type Result = ();

    fn handle(&mut self, _msg: StartActor, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[GatewayDePago] iniciando gateway");
    }
}

impl Handler<StopActor> for GatewayDePago {
    type Result = ();

    fn handle(&mut self, _msg: StopActor, ctx: &mut Context<Self>) -> Self::Result {
        println!("[GatewayDePago] Detenido");

        ctx.stop();
    }
}
