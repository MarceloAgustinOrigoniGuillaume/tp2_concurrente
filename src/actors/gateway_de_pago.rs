use actix::{Actor, Addr, Context, Handler, Message};
use serde::{Serialize, Deserialize};

use crate::deserial::event::Event;
use crate::common::interfaz_externa::EventHandler;


pub struct GatewayDePago {

}

impl GatewayDePago{

    pub fn new() -> Self {
        GatewayDePago {}
    }

}

impl Actor for GatewayDePago {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
    }

}

#[derive(Serialize, Deserialize)]
pub struct SolicitarPago {}

impl Message for SolicitarPago {
    type Result = ();
}
impl Handler<SolicitarPago> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: SolicitarPago, _ctx: &mut Context<Self>) {
    }
}

#[derive(Serialize, Deserialize)]
pub struct Commit {}

impl Message for Commit {
    type Result = ();
}
impl Handler<Commit> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: Commit, _ctx: &mut Context<Self>) {
    }
}

#[derive(Serialize, Deserialize)]
pub struct Deny {}

impl Message for Deny {
    type Result = ();
}
impl Handler<Deny> for GatewayDePago {
    type Result = ();
    fn handle(&mut self, msg: Deny, _ctx: &mut Context<Self>) {
    }
}

impl EventHandler<GatewayDePago> for GatewayDePago {
    fn handle_event(event: Event, actor: &Addr<GatewayDePago>) {
        match event.event_type.as_str() {
            "SolicitarPago" => match event.deserialize_data::<SolicitarPago>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Comensal] Error deserializando SolicitarPago: {e}")
            }
            "Commit" => match event.deserialize_data::<Commit>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Comensal] Error deserializando Commit: {e}")
            }
            "Deny" => match event.deserialize_data::<Deny>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Comensal] Error deserializando Deny: {e}")
            },
            other => eprintln!("[GatewayDePago] Evento desconocido: {other}")
        }
    }
}
