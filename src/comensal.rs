use actix::{ Actor, Addr, Context, Handler, Message };
use rand::{seq::SliceRandom, thread_rng};
use crate::common::{ estado_del_pedido::EstadoDelPedido , redirect_actor::*};
use crate::{ registro_restaurantes::RegistroRestaurantes};


pub struct Comensal {
    ubicacion: (i32, i32),
    registros_restaurantes: Vec<Addr<RedirectActor>>,
    estado_del_pedido: Option<EstadoDelPedido>,
}
impl Actor for Comensal {
    type Context = Context<Self>;
}



pub struct InformarRestaurantesCercanosA {
    pub restaurantes_cercanos: Vec<String>,
}
impl Message for InformarRestaurantesCercanosA {
    type Result = ();
}
impl Handler<InformarRestaurantesCercanosA> for Comensal {
    type Result = ();

    fn handle(&mut self, msg: InformarRestaurantesCercanosA, _ctx: &mut Context<Self>) {
        println!("Comensal: Los restaurantes cercanos son: {:?}", msg.restaurantes_cercanos);

        /*
        msg.restaurantes_cercanos.iter().for_each(|restaurante_cercano| {
            // TODO Wrapper TCP
            let restaurante = Restaurante { address: restaurante_cercano }.start();
            restaurante.do_send(PedidosDisponibles {});
        });
        */

    }
}



pub struct InformarPedidosDisponibles {
    pub menu: Vec<i32>,
}
impl Message for InformarPedidosDisponibles {
    type Result = ();
}
impl Handler<InformarPedidosDisponibles> for Comensal {
    type Result = ();

    fn handle(&mut self, msg: InformarPedidosDisponibles, _ctx: &mut Context<Self>) {
        println!("Comensal: El menu disponible es: {:?}", msg.menu);

        if let Some(monto) = msg.menu.choose(&mut thread_rng()) {
            // TODO Wrapper TCP
            /*
            let restaurante = Restaurante { address: restaurante /* TODO guardar restaurante */ }.start();
            restaurante.do_send(NuevoPedido {
                // TODO obtener mi address,
                monto,
                ubicacion_comensal: self.ubicacion,
            });
            */
        }
    }
}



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
        println!("Comensal: El pedido está {}", self.estado_del_pedido.as_ref().unwrap());
    }
}
