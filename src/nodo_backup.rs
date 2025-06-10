use actix::{ Actor, Addr, Context, Handler, Message };
use crate::common::redirect_actor::*;
use std::collections::HashMap;

// ACTOR: Mantener una copia del estado de los pedidos de los Restaurantes
//        Asegurar que los pedidos tomados sean preparados dentro de un 
//        tiempo establecido o notificar al cliente en caso contrario.

pub struct NodoBackup {
    nodos_backup: Vec<Addr<NodoBackup>>,
    // Vec<Addr<RegistroRestaurantes>>
    nodos_registro_restaurantes: Vec<Addr<RedirectActor>>,
    // HashMap<Addr<Restaurante>, Vec<(Addr<Comensal>, i32), i32>>
    backup: HashMap<String, Vec<(String, i32, (i32, i32))>>,
}
impl Actor for NodoBackup {
    type Context = Context<Self>;
}

// MENSAJES:

pub struct RestaurarOInicializarEstado {
    // pub restaurante: String ?
}
impl Message for RestaurarOInicializarEstado {
    type Result = ();
}
impl Handler<RestaurarOInicializarEstado> for NodoBackup {
    type Result = ();

    fn handle(&mut self, _msg: RestaurarOInicializarEstado, _ctx: &mut Context<Self>) {
        // Aquí se restauraría el estado desde los nodos de respaldo
        // o se inicializaría si no hay respaldo disponible.
        // se busca dentro de backup si existe un estado guardado
        println!("NodoBackup: Restaurando o inicializando el estado...");
    }
}

pub struct Guardar {
    pub restaurante: String, 
    pub comensal: String,
    pub monto: i32,
    pub ubicacion: (i32, i32),
}
impl Message for Guardar {
    type Result = ();
}
impl Handler<Guardar> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: Guardar, _ctx: &mut Context<Self>) {
        // Un comensal solo puede tener un pedido activo a la vez
        println!("NodoBackup: Guardado el pedido de {:?} por monto {} en ubicación {:?}", msg.comensal, msg.monto, msg.ubicacion);
        let pedido = self.backup.entry(msg.restaurante).or_insert_with(Vec::new);
        pedido.push((msg.comensal, msg.monto, msg.ubicacion));
    }
}

pub struct Eliminar {
    pub restaurante: String,
    pub comensal: String,
}
impl Message for Eliminar {
    type Result = ();
}
impl Handler<Eliminar> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: Eliminar, _ctx: &mut Context<Self>) {
        // Eliminar el pedido del comensal en el restaurante especificado
        if !(self.backup.contains_key(&msg.restaurante)) {
            println!("NodoBackup: No se encontró el restaurante: {}", msg.restaurante);
            return;
        }

        if let Some(pedidos) = self.backup.get_mut(&msg.restaurante) {
            let tamanio_antes_de_eliminar = pedidos.len();
            pedidos.retain(|(comensal, _, _)| comensal != &msg.comensal);
            if pedidos.len() < tamanio_antes_de_eliminar {
                println!("NodoBackup: Pedido de {} eliminado del restaurante {}.", msg.comensal, msg.restaurante);
            } else {
                println!("NodoBackup: No se encontró el pedido de {} en el restaurante {}.", msg.comensal, msg.restaurante);
            }
        }
    }
}


/*
        // OPCION 1 MALA!!
        let comensal = RedirectActor::new_string(&msg.comensal).start();
        comensal.do_send(NotifyRemoteMessage::from(
            &InformarRestaurantesCercanosA {
                restaurantes_cercanos,
            },
        ));

        // OPCION 2 MALA!!
        let mut comensal = TcpSender::new(msg.comensal.clone())
        comensal.do_send(&InformarRestaurantesCercanosA {restaurantes_cercanos,});

*/