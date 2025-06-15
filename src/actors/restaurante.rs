use actix::{Actor, Addr, Context, Handler, Message};
use serde::{Serialize, Deserialize};
use actix::AsyncContext;
use crate::actors::registro_restaurantes::Registrar;
use crate::actors::comensal::Comensal;
use crate::deserial::event::Event;
use crate::common::interfaz_externa::EventHandler;
use crate::redirect::messages::AnycastMessage;
use crate::redirect::redirect_actor::RedirectActor;
use crate::wrappers::cluster_sender::ClusterSender;
use crate::actors::comensal::InformarPedidosDisponibles;
use crate::actors::comensal::Notificar;
use crate::common::estado_del_pedido::EstadoDelPedido::EnPreparacion;
use crate::common::estado_del_pedido::EstadoDelPedido::PagoRechazado;

use crate::common::pedido::Pedido;

const MESSAGE_TIMEOUT:u64 = 1000;



pub struct Restaurante {
    address: String,
    ubicacion: (i32, i32),
    menu: Vec<i32>,
    pedidos: Vec<Pedido>,
    sender_registros_restaurantes: ClusterSender,
    sender_backups: ClusterSender,
    sender_coordinators_delivery: ClusterSender,
    sender_by_ip: ClusterSender,
}
impl Restaurante {
    pub fn new(
        address: String,
        ubicacion: (i32, i32),
        menu: Vec<i32>,
        sender_registros_restaurantes: ClusterSender,
        sender_backups: ClusterSender,
        sender_coordinators_delivery: ClusterSender,
        sender_by_ip: ClusterSender,
    ) -> Self {
        Self {
            address,
            ubicacion,
            menu,
            sender_registros_restaurantes: sender_registros_restaurantes,
            sender_backups: sender_backups,
            sender_coordinators_delivery: sender_coordinators_delivery,
            sender_by_ip: sender_by_ip,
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
    pub pedidos: Vec<Pedido>
}

impl Message for RestaurarEstado {
    type Result = ();
}
impl Handler<RestaurarEstado> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: RestaurarEstado, _ctx: &mut Context<Self>) {
        if msg.pedidos.len() > 0{
            println!("[Restaurante] Restaurando estado anterior...");
            self.pedidos = msg.pedidos;
        } else {
            println!("[Restaurante] No hay estado para restaurar");
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct PedidosDisponibles {
    pub addr_comensal: String,
}
impl Message for PedidosDisponibles {
    type Result = ();
}
impl Handler<PedidosDisponibles> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: PedidosDisponibles, _ctx: &mut Context<Self>) {
        println!("[Restaurante] Informando pedidos disponibles");
        self.sender_by_ip.do_send_to(&msg.addr_comensal, &InformarPedidosDisponibles{menu: self.menu.clone()})
    }
}


#[derive(Serialize, Deserialize)]
pub struct ProcesarPedido { }
impl Message for ProcesarPedido {
    type Result = ();
}
impl Handler<ProcesarPedido> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: ProcesarPedido, ctx: &mut Context<Self>) {
        if !self.pedidos.is_empty() {
            let pedido = self.pedidos.remove(0);
            println!(
                "[Restaurante] Procesando pedido: {:?}",
                pedido
            );

            self.sender_by_ip.do_send_to(&pedido.comensal, &Notificar{nuevo_estado_del_pedido: EnPreparacion});

            ctx.address().try_send(ProcesarPedido{}).unwrap();
        }
    }
}


#[derive(Serialize, Deserialize)]
pub struct NuevoPedido {
    pub comensal: String,
    pub monto: i32,
    pub ubicacion_comensal: (i32, i32),
}
impl Message for NuevoPedido {
    type Result = ();
}
impl Handler<NuevoPedido> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: NuevoPedido, ctx: &mut Context<Self>) {
        let pedido = Pedido {
            comensal: self.pedidos.len().to_string(),
            monto: msg.monto,
            ubicacion_comensal: msg.ubicacion_comensal,
        };
        println!("[Restaurante] Agregando nuevo pedido");
        self.pedidos.push(pedido);
        if self.pedidos.len() == 1 {
            ctx.address().try_send(ProcesarPedido{}).unwrap();
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct AceptarPago {
    comensal: String,
    monto: i32,
    ubicacion_comensal: (i32, i32),
}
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
pub struct RechazarPago {
    comensal: String,
    monto: i32,
    ubicacion_comensal: (i32, i32),
}
impl Message for RechazarPago {
    type Result = ();
}
impl Handler<RechazarPago> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: RechazarPago, _ctx: &mut Context<Self>) {

        //self.sender.do_send_to(&msg.comensal, &Notificar{nuevo_estado_del_pedido: PagoRechazado});
    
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