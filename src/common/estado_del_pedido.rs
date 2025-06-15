use serde::{Serialize, Deserialize};
use std::fmt;

#[derive(Debug, Clone)]
#[derive(Serialize, Deserialize)]
pub enum EstadoDelPedido {
    Tomado,
    EnPreparacion,
    Listo,
    EnCamino,
    Entregado,
    Pagando,
    PagoAceptado,
    Cancelado,
    PagoRechazado,
}

impl fmt::Display for EstadoDelPedido {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let res = match self {
            EstadoDelPedido::Tomado => "tomado",
            EstadoDelPedido::EnPreparacion => "en preparación",
            EstadoDelPedido::Listo => "listo",
            EstadoDelPedido::EnCamino => "en camino",
            EstadoDelPedido::Entregado => "entregado",
            EstadoDelPedido::Cancelado => "cancelado",
            EstadoDelPedido::Pagando => "pagando",
            EstadoDelPedido::PagoAceptado => "pago aceptado",
            EstadoDelPedido::PagoRechazado => "rechazado",
        };
        write!(f, "{res}")
    }
}
