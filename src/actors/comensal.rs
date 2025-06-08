use actix::{Actor, Addr, Context, Handler, Message};
use rand::seq::SliceRandom;
use rand::thread_rng;
use serde::{Deserialize, Serialize};

use crate::actors::registro_restaurantes::RestaurantesCercanosA;
use crate::actors::restaurante::NuevoPedido;
use crate::actors::restaurante::PedidosDisponibles;

use crate::common::estado_del_pedido::EstadoDelPedido;
use crate::common::event::Event;
use crate::common::interfaz_externa::EventHandler;
use crate::common::redirect_actor::NotifyRemoteMessage;
use crate::common::redirect_actor::RedirectActor;

pub struct Comensal {
    address: String,
    ubicacion: (i32, i32),
    registros_restaurantes: Vec<Addr<RedirectActor>>,
    estado_del_pedido: Option<EstadoDelPedido>,
    restaurante_elegido: Option<String>,
}
impl Comensal {
    pub fn new(
        address: String,
        ubicacion: (i32, i32),
        registros_restaurantes: Vec<Addr<RedirectActor>>,
    ) -> Self {
        Self {
            address,
            ubicacion,
            registros_restaurantes,
            estado_del_pedido: None,
            restaurante_elegido: None,
        }
    }
}
impl Actor for Comensal {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        self.registros_restaurantes
            .iter()
            .for_each(|registro_restaurantes| {
                registro_restaurantes.do_send(NotifyRemoteMessage::new(
                    "RestaurantesCercanosA",
                    &RestaurantesCercanosA {
                        comensal: self.address.clone(),
                        ubicacion: self.ubicacion.clone(),
                    },
                ));
            });
    }
}

#[derive(Serialize, Deserialize)]
pub struct InformarRestaurantesCercanosA {
    pub restaurantes_cercanos: Vec<String>,
}
impl Message for InformarRestaurantesCercanosA {
    type Result = ();
}
impl Handler<InformarRestaurantesCercanosA> for Comensal {
    type Result = ();
    fn handle(&mut self, msg: InformarRestaurantesCercanosA, _ctx: &mut Context<Self>) {
        println!(
            "[Comensal] Los restaurantes cercanos son: {:?}",
            msg.restaurantes_cercanos
        );

        if let Some(restaurante_elegido) = msg.restaurantes_cercanos.choose(&mut thread_rng()) {
            self.restaurante_elegido = Some(restaurante_elegido.clone());
            let restaurante = RedirectActor::new_string(restaurante_elegido).start();
            restaurante.do_send(NotifyRemoteMessage::new(
                "PedidosDisponibles",
                &PedidosDisponibles {},
            ));
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct InformarPedidosDisponibles {
    pub menu: Vec<i32>,
}
impl Message for InformarPedidosDisponibles {
    type Result = ();
}
impl Handler<InformarPedidosDisponibles> for Comensal {
    type Result = ();
    fn handle(&mut self, msg: InformarPedidosDisponibles, _ctx: &mut Context<Self>) {
        println!("[Comensal] El menu disponible es: {:?}", msg.menu);
        if let Some(monto) = msg.menu.choose(&mut thread_rng()) {
            if let Some(ref restaurante_elegido) = self.restaurante_elegido {
                let restaurante = RedirectActor::new_string(restaurante_elegido).start();
                restaurante.do_send(NotifyRemoteMessage::new(
                    "NuevoPedido",
                    &NuevoPedido {
                        monto: *monto,
                        ubicacion_comensal: self.ubicacion,
                    },
                ));
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct Notificar {
    pub nuevo_estado_del_pedido: EstadoDelPedido,
}
impl Message for Notificar {
    type Result = ();
}
impl Handler<Notificar> for Comensal {
    type Result = ();
    fn handle(&mut self, msg: Notificar, _ctx: &mut Context<Self>) {
        self.estado_del_pedido = Some(msg.nuevo_estado_del_pedido);
        println!(
            "[Comensal] El pedido está {}",
            self.estado_del_pedido.as_ref().unwrap()
        );
    }
}

impl EventHandler<Comensal> for Comensal {
    fn handle_event(event: Event, actor: &Addr<Comensal>) {
        match event.event_type.as_str() {
            "InformarRestaurantesCercanosA" => {
                match event.deserialize_data::<InformarRestaurantesCercanosA>() {
                    Ok(msg) => actor.do_send(msg),
                    Err(e) => eprintln!(
                        "[Comensal] Error deserializando InformarRestaurantesCercanosA: {e}"
                    ),
                }
            }
            "InformarPedidosDisponibles" => {
                match event.deserialize_data::<InformarPedidosDisponibles>() {
                    Ok(msg) => actor.do_send(msg),
                    Err(e) => {
                        eprintln!("[Comensal] Error deserializando InformarPedidosDisponibles: {e}")
                    }
                }
            }
            "Notificar" => match event.deserialize_data::<Notificar>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Comensal] Error deserializando Notificar: {e}"),
            },
            other => eprintln!("[Comensal] Evento desconocido: {other}"),
        }
    }
}
