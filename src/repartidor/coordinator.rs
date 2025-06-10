use actix::prelude::*;

use std::collections::HashMap;


use crate::repartidor::messages::{Order, Location};
use crate::repartidor::distributed_messages::*;

use crate::repartidor::distributed_manager::DistributedManager;

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::hash::Hash;

use rand::thread_rng;
use rand::Rng;
use rand::prelude::SliceRandom;

use crate::net::tcp_sending::TcpSender;

use std::pin::Pin;
use actix::fut::wrap_future;


//use crate::common::redirect_actor::*;
//use serde::Serialize;
//use serde::de::DeserializeOwned;

const TIMEOUT_ELECTION:u64 = 500;
const TIMEOUT_HEARBEAT:u64 = 500;

pub type ResponseHandler = TcpSender;//RedirectSender;

fn get_response_handler(adr: &String) -> ResponseHandler{
    TcpSender::new(adr.to_string())
    //RedirectSender::new(RedirectActor::new_string(adr).start())
}

type TypeID = u64;


// Define the actor
pub struct DeliveryCoordinator {
    pub (in crate::repartidor) registered_deliveries: HashMap<String, Option<Order>>,

    //pending_orders_indexs: HashMap<TypeID, usize>,
    pub (in crate::repartidor) pending_orders: HashMap<TypeID, Order>, //Vec<Order>,
    pub (in crate::repartidor) count_act: i32,

    pub (in crate::repartidor) manager: DistributedManager,
}

impl DeliveryCoordinator {
    pub fn new(manager: DistributedManager) -> Self {
        DeliveryCoordinator {
            registered_deliveries: HashMap::new(),
            pending_orders: HashMap::new(),
            count_act:4,

            manager: manager,
        }
    }

    pub (in crate::repartidor) fn should_allow()->bool{
        let mut rng = rand::thread_rng();

        let allow: bool = rng.r#gen(); // randomly true or false

        allow
    }

    pub (in crate::repartidor) fn add_pending(&mut self, order : &Order){

        self.pending_orders.insert(DeliveryCoordinator::get_order_id(order), order.clone());
    }

    pub (in crate::repartidor) fn take_order(&mut self, delivery_adr: &String, order : &Order) -> bool{
        let id = DeliveryCoordinator::get_order_id(order);
        if self.pending_orders.contains_key(&id) {
            self.count_act+=1;
            self.add_pending(&Order::new(&"127.0.0.1:10000".to_string(), (self.count_act,self.count_act), (3,3)));

        //if let Some(value) = self.pending_orders.remove(&id) {
            if DeliveryCoordinator::should_allow() {
                let _ = self.pending_orders.remove(&id);
                println!("[Coordinator Delivery] took order? {:?}",order);

                self.registered_deliveries.insert(delivery_adr.to_string(), Some(order.clone()));

                return true;
            }

            println!("[Coordinator Delivery] Randomly blocked TAKE!?");

            return false;
        }    

        println!("[Coordinator Delivery] Order not found at remove");
        false
    }




    pub fn get_sender_actor(&self, adr: &String) -> ResponseHandler{
        get_response_handler(adr)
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
        //self.manager.send_election();

        _ctx.address().do_send(RestartLeaderElection::new())
        /*
        ctx.spawn(
            async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                println!("Async init logic finished");
            }
            .into_actor(self)
            .map(|_, _actor, _ctx| {
                println!("Back in actor after async");
            }),
        );
        */
    }
}

impl Handler<ElectionMessage> for DeliveryCoordinator {
    //type Result = ();
    type Result = ();

    fn handle(&mut self, msg: ElectionMessage, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.handle_election(&msg);        
    }
}


impl Handler<AckMessage> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: AckMessage, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.handle_ack(&msg); 
    }
}

impl Handler<NewLeaderMessage> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: NewLeaderMessage, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.handle_new_leader(&msg);
    }
}



#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct RestartLeaderElection {
}
impl RestartLeaderElection  {
    pub fn new() -> Self {
        RestartLeaderElection  {
        }
    }
}

// Mensaje que se envia a si mismo.
impl Handler<RestartLeaderElection> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: RestartLeaderElection, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.send_election();

        let fut = async move {
            println!("SENT ELECTION ... now wait for timeout");
            tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_ELECTION)).await;
        };

        Box::pin(fut.into_actor(self)
            .map(|result, self_actor, _ctx| {
                let _received_ack = self_actor.manager.received_ack();
                println!("AFTER ELECTION SLEEP RECEIVED ACK? {}", _received_ack);
            })
        )

    }
}

