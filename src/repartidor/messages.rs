use actix::prelude::*;
use serde::{Serialize, Deserialize};
// Define a message that can be sent to the actor


pub type Location = (i32, i32);

pub const ERROR_ALREADY_TAKEN: &str = "Not Allowed!";
pub const ERROR_HAS_ACTIVE_ORDER: &str = "Already have active order!";


#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Order{
    pub client_adr: String,
    pub client_location: Location,
    pub restaurant_location: Location,
    //pub order_price: u32,
}

impl Order {
    pub fn new(client_adr: &String, client_location: Location, restaurant_location: Location) -> Self {
        Order {
            client_adr: client_adr.to_string(),
            client_location,
            restaurant_location,
        }
    }
}


#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DeliveryState {
    pub active_order: Option<Order>
}

impl DeliveryState {
    pub fn new(order: Option<Order>)->Self {
        DeliveryState{
            active_order: order
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct AskCurrentOrders{
    pub address: String,
    pub location: Location,
}

impl AskCurrentOrders {
    pub fn new(address: &String, location: Location) -> Self {
        AskCurrentOrders {
            address: address.to_string(),
            location: location
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RegisterDelivery{
    pub address: String,
    pub location: Location,
}

impl RegisterDelivery {
    pub fn new(address: &String, location: Location) -> Self {
        RegisterDelivery {
            address: address.to_string(),
            location
        }
    }
}


// Coordinator can answer with This message
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct PreviousDeliveryState {
    pub state: DeliveryState,
}

impl PreviousDeliveryState  {
    pub fn new(state: DeliveryState) -> Self {
        PreviousDeliveryState  {
            state
        }
    }
}

// Or ... If there is no previous order, instead notify available orders
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ListActiveOrders{
    pub orders: Vec<Order>,
}

impl ListActiveOrders {
    pub fn new(orders: Vec<Order>) -> Self {
        ListActiveOrders {
            orders
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct DispatchOrder{
    pub order: Order
}

impl DispatchOrder {
    pub fn new(order: Order) -> Self {
        DispatchOrder {
            order
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NotifyFinishOrder{
    pub delivery_addr: String,
    pub order: Order
}

impl NotifyFinishOrder {
    pub fn new(delivery_addr: &String,order: Order) -> Self {
        NotifyFinishOrder {
            delivery_addr:delivery_addr.to_string(),
            order:order
        }
    }
}







// Here we could prob simplify If we had return types. Instead of having async message/action notification
// of wether it succesfully took it.
// Race for Order !! / Take order messages.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct TakeOrder{
    pub order: Order,
    pub delivery_adr: String
}

impl TakeOrder {
    pub fn new(delivery_adr: String, order: Order) -> Self {
        TakeOrder {
            delivery_adr, 
            order
        }
    }
}



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct TakeActionFailed {
    pub msg: String,
}

impl TakeActionFailed {
    pub fn with_msg(msg: &str) -> Self {
        TakeActionFailed {
            msg: msg.to_string()
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct TakeActionSuccess {
    pub order: Order,
}

impl TakeActionSuccess {
    pub fn new(order: Order) -> Self {
        TakeActionSuccess {
            order
        }
    }
}





#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct DeliveryAliveCheck {
    pub has_order: bool,
}

impl DeliveryAliveCheck {
    pub fn new(has_order: bool) -> Self {
        DeliveryAliveCheck {
            has_order: has_order
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct DeliveryAliveResponse {
    pub delivery_addr: String,
    pub refresh: bool,
}

impl DeliveryAliveResponse {
    pub fn new(delivery_addr: &String,refresh: bool) -> Self {
        DeliveryAliveResponse {
            refresh: refresh,
            delivery_addr: delivery_addr.to_string()
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NotifyPendingOrder {
    pub order: Order,
}

impl NotifyPendingOrder {
    pub fn new(order: &Order) -> Self {
        NotifyPendingOrder {
            order: order.clone()
        }
    }
}
