use actix::{Actor, Context, Handler, Message};
use serde::{Deserialize, Serialize};

pub struct Restaurante {}
impl Restaurante {}
impl Actor for Restaurante {
    type Context = Context<Self>;
}

#[derive(Serialize, Deserialize)]
pub struct PedidosDisponibles {}
impl Message for PedidosDisponibles {
    type Result = ();
}
impl Handler<PedidosDisponibles> for Restaurante {
    type Result = ();
    fn handle(&mut self, _msg: PedidosDisponibles, _ctx: &mut Context<Self>) {}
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
    fn handle(&mut self, _msg: NuevoPedido, _ctx: &mut Context<Self>) {}
}
