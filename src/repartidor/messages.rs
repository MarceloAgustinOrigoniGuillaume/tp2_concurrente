use actix::prelude::*;
use serde::{Serialize, Deserialize};
// Define a message that can be sent to the actor


pub type Location = (i32, i32);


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
            client_location: client_location,
            restaurant_location: restaurant_location,
        }
    }
}


/* // Se podria tener uno separado?
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct AskCurrentOrders{
    pub address: String,
    pub location: Location,
}

impl AskCurrentOrders {
    pub fn new(address: &String, location: Location) -> Self {
        RegisterDelivery {
            address: address.to_string(),
            location: location
        }
    }
}
*/




#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct RegisterDelivery{
    pub address: String,
    pub location: Location,
}

impl RegisterDelivery {
    pub fn new(address: &String, location: Location) -> Self {
        RegisterDelivery {
            address: address.to_string(),
            location: location
        }
    }
}


// Coordinator can answer with This message
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct PreviousActiveOrder{
    pub order: Order,
}

impl PreviousActiveOrder {
    pub fn new(order: Order) -> Self {
        PreviousActiveOrder {
            order: order
        }
    }
}

// Or ... If there is no previous order, instead notify available orders
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct ListActiveOrders{
    pub orders: Vec<Order>,
}

impl ListActiveOrders {
    pub fn new(orders: Vec<Order>) -> Self {
        ListActiveOrders {
            orders: orders
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct DispatchOrder{
    pub order: Order
}

impl DispatchOrder {
    pub fn new(order: Order) -> Self {
        DispatchOrder {
            order: order
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct FinishOrder{
    pub order: Order
}

impl FinishOrder {
    pub fn new(order: Order) -> Self {
        FinishOrder {
            order: order
        }
    }
}







// Here we could prob simplify If we had return types. Instead of having async message/action notification
// of wether it succesfully took it.
// Race for Order !! / Take order messages.
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct TakeOrder{
    pub order: Order,
    pub delivery_adr: String
}

impl TakeOrder {
    pub fn new(delivery_adr: String, order: Order) -> Self {
        TakeOrder {
            delivery_adr: delivery_adr, 
            order: order
        }
    }
}



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct TakeActionFailed {
    pub msg: String,
}

impl TakeActionFailed {
    pub fn with_msg(msg: &str) -> Self {
        TakeActionFailed {
            msg: msg.to_string()
        }
    }


    pub fn new() -> Self {
        TakeActionFailed {
            msg: "".to_string()
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct TakeActionSuccess {
    pub order: Order,
}

impl TakeActionSuccess {
    pub fn new(order: Order) -> Self {
        TakeActionSuccess {
            order: order
        }
    }
}
















