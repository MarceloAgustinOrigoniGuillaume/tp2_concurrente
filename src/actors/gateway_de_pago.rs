use crate::deserial::event::Event;
use crate::wrappers::cluster_sender::ClusterSender;
use actix::AsyncContext;
use actix::{Actor, Addr, Context, Handler, Message};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoDelPago {
    Iniciado,
    Preparado,
    Confirmado,
    Abortado,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Pago {
    estado: EstadoDelPago,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SolicitudDePago {
    restaurante: String,
    comensal: String,
    timestamp: u64,
}

pub struct GatewayDePago {
    address: String,
    cuentas: HashMap<(String, String, u64), Pago>,
    solicitudes_de_pago: Vec<SolicitudDePago>,
    registros_restaurantes: ClusterSender,
    sender_by_ip: ClusterSender,
}

impl GatewayDePago {
    pub fn new(
        address: String,
        registros_restaurantes: ClusterSender,
        sender_by_ip: ClusterSender,
    ) -> Self {
        GatewayDePago {
            address,
            cuentas: HashMap::new(),
            solicitudes_de_pago: Vec::new(),
            registros_restaurantes,
            sender_by_ip,
        }
    }
}

impl Actor for GatewayDePago {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {}
}

#[derive(Serialize, Deserialize)]
pub struct SolicitarPago {
    restaurante: String,
    comensal: String,
    timestamp: u64,
}

impl Message for SolicitarPago {
    type Result = ();
}
impl Handler<SolicitarPago> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: SolicitarPago, ctx: &mut Context<Self>) {
        let key = (
            msg.restaurante.clone(),
            msg.comensal.clone(),
            msg.timestamp.clone(),
        );
        if self.cuentas.contains_key(&key) {
            println!(
                "[GatewayDePago] La solicitud {:?} ya existe en el HashMap",
                key
            );
        } else {
            println!("[GatewayDePago] Solicitud de pago tomada {:?}", key);
            let solicitud = SolicitudDePago {
                restaurante: msg.restaurante,
                comensal: msg.comensal,
                timestamp: msg.timestamp,
            };
            self.solicitudes_de_pago.push(solicitud);
            if self.solicitudes_de_pago.len() == 1 {
                ctx.address().try_send(ProcesarPago {}).unwrap();
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct ProcesarPago {}

impl Message for ProcesarPago {
    type Result = ();
}
impl Handler<ProcesarPago> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: ProcesarPago, _ctx: &mut Context<Self>) {}
}

#[derive(Serialize, Deserialize)]
pub struct Commit {}

impl Message for Commit {
    type Result = ();
}
impl Handler<Commit> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: Commit, _ctx: &mut Context<Self>) {}
}

#[derive(Serialize, Deserialize)]
pub struct Deny {}

impl Message for Deny {
    type Result = ();
}
impl Handler<Deny> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: Deny, _ctx: &mut Context<Self>) {}
}
