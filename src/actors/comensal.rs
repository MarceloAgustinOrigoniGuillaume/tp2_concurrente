use crate::actors::registro_restaurantes::RestaurantesCercanosA;
use crate::actors::restaurante::{NuevoPedido, PedidosDisponibles};
use crate::common::estado_del_pedido::EstadoDelPedido;
use crate::common::signal_messages::{StartActor, StopActor};
use crate::wrappers::cluster_sender::ClusterSender;
use actix::{Actor, ActorContext, Context, Handler, Message};
use rand::seq::SliceRandom;
use rand::thread_rng;
use serde::{Deserialize, Serialize};

/// Modelará la app para los comensales.
///
/// Solicita pedidos y recibe notificaciones de estado.
pub struct Comensal {
    address: String,
    ubicacion: (i32, i32),
    registros_restaurantes: ClusterSender,
    restaurante: ClusterSender,
    estado_del_pedido: Option<EstadoDelPedido>,
    restaurante_elegido: Option<String>,
}
impl Comensal {
    pub fn new(
        address: String,
        ubicacion: (i32, i32),
        registros_restaurantes: ClusterSender,
        restaurante: ClusterSender,
    ) -> Self {
        Self {
            address,
            ubicacion,
            registros_restaurantes,
            restaurante,
            estado_del_pedido: None,
            restaurante_elegido: None,
        }
    }
}
impl Actor for Comensal {
    type Context = Context<Self>;
    fn stopped(&mut self, _ctx: &mut Self::Context) {
        self.registros_restaurantes.on_stop(&self.address);
    }
}
impl Handler<StartActor> for Comensal {
    type Result = ();
    fn handle(&mut self, _msg: StartActor, _ctx: &mut Context<Self>) -> Self::Result {
        self.registros_restaurantes
            .do_send_any(RestaurantesCercanosA {
                comensal: self.address.clone(),
                ubicacion: self.ubicacion,
            });
    }
}

impl Handler<StopActor> for Comensal {
    type Result = ();
    fn handle(&mut self, _msg: StopActor, ctx: &mut Context<Self>) -> Self::Result {
        ctx.stop();
    }
}

/// Recibe la lista de restaurantes cercanos a el de un registro al que se consulto.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct InformarRestaurantesCercanosA {
    pub restaurantes_cercanos: Vec<String>,
}
impl Handler<InformarRestaurantesCercanosA> for Comensal {
    type Result = ();
    fn handle(&mut self, msg: InformarRestaurantesCercanosA, _ctx: &mut Context<Self>) {
        if let Some(restaurante_elegido) = msg.restaurantes_cercanos.choose(&mut thread_rng()) {
            println!(
                "[Comensal | {:?}] Los restaurantes cercanos son: {:?}, el comensal eligio: {:?}",
                self.address, msg.restaurantes_cercanos, restaurante_elegido
            );
            self.restaurante_elegido = Some(restaurante_elegido.clone());
            self.restaurante.do_send_to(
                restaurante_elegido,
                &PedidosDisponibles {
                    addr_comensal: self.address.clone(),
                },
            );
        } else {
            println!("[Comensal | {:?}] No hay restaurantes", self.address);
        }
    }
}

/// Recibe la lista de pedidos disponibles de un restaurante al que se consulto.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct InformarPedidosDisponibles {
    pub menu: Vec<i32>,
}
impl Handler<InformarPedidosDisponibles> for Comensal {
    type Result = ();
    fn handle(&mut self, msg: InformarPedidosDisponibles, _ctx: &mut Context<Self>) {
        if let Some(monto) = msg.menu.choose(&mut thread_rng()) {
            println!(
                "[Comensal | {:?}] El menu disponible es: {:?}, el comensal eligio: {:?}",
                self.address, msg.menu, monto
            );
            if let Some(ref restaurante_elegido) = self.restaurante_elegido {
                self.restaurante.do_send_to(
                    restaurante_elegido,
                    &NuevoPedido {
                        comensal: self.address.clone(),
                        monto: *monto,
                        ubicacion_comensal: self.ubicacion,
                    },
                );
            } else {
                panic!(
                    "[Error:Unreachable] Si el comensal eligio algo del menu tendria que haber elegido un restaurante"
                );
            }
        } else {
            println!(
                "[Comensal | {:?}] El menu del restaurante elegido esta vacio",
                self.address
            );
        }
    }
}

/// Recibe el actualizaciones del estado de su pedido y lo muestra por pantalla.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct Notificar {
    pub nuevo_estado_del_pedido: EstadoDelPedido,
}
impl Handler<Notificar> for Comensal {
    type Result = ();
    fn handle(&mut self, msg: Notificar, _ctx: &mut Context<Self>) {
        self.estado_del_pedido = Some(msg.nuevo_estado_del_pedido);
        println!(
            "[Comensal | {:?}] El pedido está {}",
            self.address,
            self.estado_del_pedido.as_ref().unwrap()
        );
    }
}
