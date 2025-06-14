use actix::{Actor, Addr, Context, Handler, Message};
use serde::{Serialize, Deserialize};

use crate::actors::registro_restaurantes::Registrar;

use crate::deserial::event::Event;
use crate::common::interfaz_externa::EventHandler;
use crate::redirect::messages::AnycastMessage;
use crate::redirect::redirect_actor::RedirectActor;

#[derive(Serialize, Deserialize)]
struct Pedido {
    comensal: String,
    monto: i32,
    ubicacion_comensal: (i32, i32),
}

pub struct Restaurante {
    address: String,
    ubicacion: (i32, i32),
    menu: Vec<i32>,
    nodos_coordinadores: Vec<Addr<RedirectActor>>,
    nodos_backup: Vec<Addr<RedirectActor>>,

    pedidos: Vec<Pedido>
}
impl Restaurante {
    pub fn new(
        address: String,
        ubicacion: (i32, i32),
        menu: Vec<i32>,
        nodos_coordinadores: Vec<Addr<RedirectActor>>,
        nodos_backup: Vec<Addr<RedirectActor>>,
    ) -> Self {
        Self {
            address,
            ubicacion,
            menu,
            nodos_coordinadores,
            nodos_backup,
            pedidos: Vec::new()
        }
    }
}
impl Actor for Restaurante {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        // TODO
        let registro_restaurantes = RedirectActor::new("127.0.0.1:50050").start();
        registro_restaurantes.do_send(AnycastMessage::new(
            "Registrar",
            &Registrar {
                restaurante: self.address.clone(),
                ubicacion: self.ubicacion,
            },
        ));
    }
}

#[derive(Serialize, Deserialize)]
pub struct RestaurarEstado {
    pub pedidos: Vec<(String, i32, (i32, i32))>
}
impl Message for RestaurarEstado {
    type Result = ();
}
impl Handler<RestaurarEstado> for Restaurante {
    type Result = ();
    fn handle(&mut self, _msg: RestaurarEstado, _ctx: &mut Context<Self>) {
        // TODO
    }
}

#[derive(Serialize, Deserialize)]
pub struct PedidosDisponibles {}
impl Message for PedidosDisponibles {
    type Result = ();
}
impl Handler<PedidosDisponibles> for Restaurante {
    type Result = ();
    fn handle(&mut self, _msg: PedidosDisponibles, _ctx: &mut Context<Self>) {
        // TODO
    }
}

#[derive(Serialize, Deserialize)]
pub struct NuevoPedido {
    pub monto: i32,
    pub ubicacion_comensal: (i32, i32),
}
impl Message for NuevoPedido {
    type Result = ();
}
impl Handler<NuevoPedido> for Restaurante {
    type Result = ();
    fn handle(&mut self, _msg: NuevoPedido, _ctx: &mut Context<Self>) {
        // TODO
    }
}

#[derive(Serialize, Deserialize)]
pub struct AceptarPago {}
impl Message for AceptarPago {
    type Result = ();
}
impl Handler<AceptarPago> for Restaurante {
    type Result = ();
    fn handle(&mut self, _msg: AceptarPago, _ctx: &mut Context<Self>) {
        // TODO
    }
}

#[derive(Serialize, Deserialize)]
pub struct RechazarPago {}
impl Message for RechazarPago {
    type Result = ();
}
impl Handler<RechazarPago> for Restaurante {
    type Result = ();
    fn handle(&mut self, _msg: RechazarPago, _ctx: &mut Context<Self>) {
        // TODO
    }
}

impl EventHandler<Restaurante> for Restaurante {
    fn handle_event(event: Event, actor: &Addr<Restaurante>) {
        match event.event_type.as_str() {
            "RestaurarEstado" => match event.deserialize_data::<RestaurarEstado>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Restaurante] Error deserializando RestaurarEstado: {e}")
            },
            "PedidosDisponibles" => match event.deserialize_data::<PedidosDisponibles>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Restaurante] Error deserializando PedidosDisponibles: {e}")
            },
            "NuevoPedido" => match event.deserialize_data::<NuevoPedido>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Restaurante] Error deserializando NuevoPedido: {e}")
            },
            "AceptarPago" => match event.deserialize_data::<AceptarPago>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Restaurante] Error deserializando AceptarPago: {e}")
            },
            "RechazarPago" => match event.deserialize_data::<RechazarPago>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Restaurante] Error deserializando RechazarPago: {e}")
            },
            other => eprintln!("[Restaurante] Evento desconocido: {other}")
        }
    }
}