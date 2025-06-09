use actix::prelude::*;

use std::collections::HashMap;

use crate::common::redirect_actor::*;
use crate::repartidor::messages::*;

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::hash::Hash;


type Location = (i32, i32);
type TypeID = u64;

// Define the actor
pub struct DeliveryCoordinator {
    coordinator_peers: Vec<Addr<RedirectActor>>,
    registered_deliveries: HashMap<String, Location>,
    taken_orders: HashMap<String, Order>,
    pending_orders: HashMap<TypeID, Order>,
}

impl DeliveryCoordinator {
    pub fn new(coordinator_peers: Vec<Addr<RedirectActor>>) -> Self {
        DeliveryCoordinator {
            coordinator_peers: coordinator_peers,
            registered_deliveries: HashMap::new(),
            taken_orders: HashMap::new(),
            pending_orders: HashMap::new(),
        }
    }

    pub fn get_order_id(order: &Order) -> TypeID {
        let mut hasher = DefaultHasher::new();

        order.client_adr.hash(&mut hasher);
        order.restaurant_location.hash(&mut hasher); 
        // skip client_location, assumed not needed.

        hasher.finish()
    }
}

// Implement the Actor trait for your actor
impl Actor for DeliveryCoordinator {
    type Context = Context<Self>; // This is the actor’s execution context

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Coordinator Delivery] Started should check for leader and/or a copy of data?");
    }
}



impl Handler<RegisterDelivery> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: RegisterDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] Received Register ... {} , location {:?}", msg.address, msg.location);
    }
}

