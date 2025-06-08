use std::fmt;
use serde::Serialize;
use serde::Deserialize;

#[derive(Serialize, Deserialize)]
pub enum EstadoDelPedido {
    EnPreparacion,
    Listo,
    EnCamino,
    Entregado,
    Cancelado,
    PagoRechazado,
}

impl fmt::Display for EstadoDelPedido {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let res = match self {
            EstadoDelPedido::EnPreparacion => "en preparación",
            EstadoDelPedido::Listo => "listo",
            EstadoDelPedido::EnCamino => "en camino",
            EstadoDelPedido::Entregado => "entregado",
            EstadoDelPedido::Cancelado => "cancelado",
            EstadoDelPedido::PagoRechazado => "rechazado",
        };
        write!(f, "{res}")
    }
}