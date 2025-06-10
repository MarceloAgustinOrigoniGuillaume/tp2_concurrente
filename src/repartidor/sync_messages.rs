use actix::prelude::*;
use crate::repartidor::messages::{Order,DeliveryState};
use serde::{Serialize, Deserialize};


#[derive(Debug, Deserialize, Serialize)]
pub struct RegisteredDeliveryEntry {
    pub delivery: String,
    pub state: DeliveryState,
}
#[derive(Message, Deserialize, Serialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct CoordinatorJoinState {
    pub leader: Option<String>, 
    pub deliveries: Vec<RegisteredDeliveryEntry>,
    pub orders: Vec<Order>,
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ForwardNewDelivery {
    pub delivery_addr: String
}

impl ForwardNewDelivery {
    pub fn new(addr: String) -> Self {
        ForwardNewDelivery {
            delivery_addr: addr
        }
    }
}



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ForwardNewOrder {
    pub order: Order
}

impl ForwardNewOrder {
    pub fn new(order: Order) -> Self {
        ForwardNewOrder {
            order
        }
    }
}



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ForwardFinishedOrder {
    pub delivery_addr: String,
    pub order: Order
}

impl ForwardFinishedOrder {
    pub fn new(delivery_addr: &String, order: &Order) -> Self {
        ForwardFinishedOrder {
            delivery_addr: delivery_addr.to_string(),
            order:order.clone()
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ForwardTakeOrder {
    pub delivery_addr: String,
    pub order: Order
}

impl ForwardTakeOrder {
    pub fn new(delivery_addr: &String, order: &Order) -> Self {
        ForwardTakeOrder {
            delivery_addr: delivery_addr.to_string(),
            order:order.clone()
        }
    }
}



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NotifyTakenOrder {
    pub delivery_addr: String,
    pub order: Order
}

impl NotifyTakenOrder {
    pub fn new(delivery_addr: &String, order: &Order) -> Self {
        NotifyTakenOrder {
            delivery_addr: delivery_addr.to_string(),
            order:order.clone()
        }
    }
}



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NotifyDeliveryWasRemoved {
    pub delivery_addr: String,
}

impl NotifyDeliveryWasRemoved {
    pub fn new(delivery_addr: &String) -> Self {
        NotifyDeliveryWasRemoved {
            delivery_addr: delivery_addr.to_string(),
        }
    }
}















