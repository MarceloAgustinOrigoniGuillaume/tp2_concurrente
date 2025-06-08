use actix::{ Actor, Addr, Context, Handler, Message };
use std::collections::HashMap;

use crate::common::{ redirect_actor::*};
use crate::comensal::*;


pub struct RegistroRestaurantes {
    nodos_registros: Vec<String>,
    restaurantes: HashMap<String, (i32, i32)>,
}
impl Actor for RegistroRestaurantes {
    type Context = Context<Self>;
}



#[derive(Clone)]
pub struct Registrar {
    pub restaurante: String,
    pub ubicacion: (i32, i32),
}
impl Message for Registrar {
    type Result = ();
}
impl Handler<Registrar> for RegistroRestaurantes {
    type Result = ();

    fn handle(&mut self, msg: Registrar, _ctx: &mut Context<Self>) {
        if self.restaurantes.contains_key(&msg.restaurante) {
            return;
        }

        self.restaurantes.insert(msg.restaurante.clone(), msg.ubicacion);
        println!("RegistroRestaurantes: Se registró el restaurante: {} en la ubicación: {}, {}", msg.restaurante, msg.ubicacion.0, msg.ubicacion.1);
        /*
        // TODO Wrapper TCP
        self.nodos_registros.iter().for_each(|nodo_registro| {
            let nodo = RegistroRestaurantes { address: nodo_registro }.start();
            nodo.do_send(msg.clone());
        });
        */
    }
}



#[derive(Clone)]
pub struct Eliminar {
    pub restaurante: String
}
impl Message for Eliminar {
    type Result = ();
}
impl Handler<Eliminar> for RegistroRestaurantes {
    type Result = ();

    fn handle(&mut self, msg: Eliminar, _ctx: &mut Context<Self>) {
        if !self.restaurantes.contains_key(&msg.restaurante) {
            return;
        }

        self.restaurantes.remove(&msg.restaurante);
        println!("RegistroRestaurantes: Se borro el restaurante: {}", msg.restaurante);
        /*
        // TODO Wrapper TCP
        self.nodos_registros.iter().for_each(|nodo_registro| {
            let nodo = RegistroRestaurantes { address: nodo_registro }.start();
            nodo.do_send(msg.clone());
        });

        */
    }
}



pub struct RestaurantesCercanosA {
    pub comensal: String,
    pub ubicacion: (i32, i32)
}
impl Message for RestaurantesCercanosA {
    type Result = ();
}
impl Handler<RestaurantesCercanosA> for RegistroRestaurantes {
    type Result = ();

    fn handle(&mut self, msg: RestaurantesCercanosA, _ctx: &mut Context<Self>) {
        println!("RegistroRestaurantes: El comensal: {} quiere conocer sus restaurantes mas cercanos", msg.comensal);
        // TODO Wrapper TCP
        let comensal = RedirectActor::new_str(&msg.comensal).start();
        let restaurantes_cercanos: Vec<String> = self.restaurantes.keys().cloned().collect(); // TODO solo cercanos no todos
        
        // TIENE QUE IMPLEMENTAR SERIALIZABLE!
        comensal.do_send(
            NotifyRemoteMessage::new("InformarRestaurantesCercanosA",
                        &InformarRestaurantesCercanosA {restaurantes_cercanos}
                )
            );
    }
}