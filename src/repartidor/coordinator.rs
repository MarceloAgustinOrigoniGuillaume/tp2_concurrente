use actix::prelude::*;

use std::collections::HashMap;
use serde::{Serialize, Deserialize};


use crate::repartidor::messages::{Order,DeliveryState, TakeActionSuccess, TakeActionFailed, DispatchOrder};
use crate::repartidor::distributed_messages::*;
use crate::repartidor::sync_messages::*;

use crate::repartidor::distributed_manager::DistributedManager;

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::hash::Hash;

use rand::Rng;

use crate::net::tcp_sending::TcpSender;
use crate::net::redirector::Redirector;


const DELAY_HEARBEAT:u64 = 1000;
const TIMEOUT_MESSAGE:u64 = 300;

const TIMEOUT_ELECTION:u64 = TIMEOUT_MESSAGE;

const TIMEOUT_HEARTBEAT:u64 = DELAY_HEARBEAT+ TIMEOUT_MESSAGE;

const TIMEOUT_REGISTER:u64 = 2*TIMEOUT_MESSAGE;

const MAX_MISSED_HEARTBEAT:usize = 4;

pub type ResponseHandler = TcpSender;//RedirectSender;

pub fn get_sender_for_addr(adr: &String) -> ResponseHandler{
    TcpSender::new(adr.to_string())
}

type TypeID = u64;


fn mock_data(res: &mut DeliveryCoordinator){
    

    let client_adr = "127.0.0.1:5000".to_string();
    res.add_pending(&Order::new(&client_adr, (0,0), (2,2)));
    res.add_pending(&Order::new(&client_adr, (0,0), (3,3)));
}


// Define the actor
pub struct DeliveryCoordinator {
    pub (in crate::repartidor) registered_deliveries: HashMap<String, DeliveryState>,

    //pending_orders_indexs: HashMap<TypeID, usize>,
    pub (in crate::repartidor) pending_orders: HashMap<TypeID, Order>, //Vec<Order>,
    pub (in crate::repartidor) count_act: i32,

    pub (in crate::repartidor) manager: DistributedManager,

    should_do_initial_selection: bool
}

impl DeliveryCoordinator {


    pub fn new(manager: DistributedManager) -> Self {
        let mut res = DeliveryCoordinator {
            registered_deliveries: HashMap::new(),
            pending_orders: HashMap::new(),
            count_act:4,

            manager,
            should_do_initial_selection: true,
        };

        mock_data(&mut res);

        res
    }

    pub fn show_status(&self){
        println!("[Coordinator Delivery] STATUS:\n\ndelivering:{:?}\n\npending orders:{:?}", self.registered_deliveries, self.pending_orders);
    }

    pub (in crate::repartidor) fn add_register(&mut self, delivery_addr: &String, state: DeliveryState){
        self.registered_deliveries.insert(delivery_addr.to_string(), state);
    }

    pub (in crate::repartidor) fn new_register(&mut self, delivery_addr: &String) -> Option<DeliveryState>{
            match self.registered_deliveries.entry(delivery_addr.to_string()) {
                std::collections::hash_map::Entry::Occupied(entry) => {
                    Some(entry.get().clone())
                },

                std::collections::hash_map::Entry::Vacant(entry) => {
                    println!("[Coordinator Delivery] Not registered delivery {}, adding.", delivery_addr);
                    entry.insert(DeliveryState::new(None)); // insert returns a mutable reference if needed
                    None
                }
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

    pub (in crate::repartidor) fn finish_order(&mut self, delivery_adr: &String, order : &Order) -> bool{
        
        match self.registered_deliveries.get_mut(delivery_adr) {
            Some(state) => {
                // Check If order is the order!
                match &state.active_order {
                    Some(saved_order) => {
                        let id = DeliveryCoordinator::get_order_id(order);
                        let id_saved = DeliveryCoordinator::get_order_id(&saved_order);

                        if id_saved == id{
                            state.active_order = None;
                            return true;
                        }
                        false
                    }
                    None=> false
                }
            },
            None => false
        }
    }


    // Lets not check, just override! Since its supposed to be from the leader!
    pub (in crate::repartidor) fn register_taken_order(&mut self, delivery_adr: &String, order : &Order){
        let id = DeliveryCoordinator::get_order_id(order);
        let _ = self.pending_orders.remove(&id);
        println!("[Coordinator Delivery] Registered TAKEN order {:?} by {}",order, delivery_adr);

        self.registered_deliveries.insert(delivery_adr.to_string(), 
                                          DeliveryState::new(Some(order.clone())));

    }

    fn take_order(&mut self, delivery_adr: &String, order : &Order) -> bool{
        let id = DeliveryCoordinator::get_order_id(order);
        if self.pending_orders.contains_key(&id) {

            if DeliveryCoordinator::should_allow() {
                let _ = self.pending_orders.remove(&id);
                println!("[Coordinator Delivery] Registered TAKEN order {:?} by {}",order, delivery_adr);

                self.registered_deliveries.insert(delivery_adr.to_string(), 
                                                  DeliveryState::new(Some(order.clone())));

                return true;
            }

            println!("[Coordinator Delivery] Randomly blocked TAKE!?");

            return false;
        }    

        println!("[Coordinator Delivery] Order not found at remove");
        false
    }

    pub (in crate::repartidor) fn handle_take_order(&mut self, delivery_adr: &String, order : &Order) -> bool{
        let mut sender = get_sender_for_addr(delivery_adr);

        // Check no active order is in place.
        match self.registered_deliveries.entry(delivery_adr.to_string()) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                
                match entry.get().active_order {
                    Some(_) => {
                        sender.do_send(
                            &TakeActionFailed::with_msg("Already have active order!")
                        );
                        return false;
                    }, 
                    _=>{}
                }
            },
            _=>{
                // Handle/notify not registered? / add it? who knows! for now just ignore it
                println!("[Coordinator Delivery] Received Take order from unregistered Delivery! {}", delivery_adr);
                return false;
            }
        };

        if self.take_order(delivery_adr, order) {
            sender.do_send(
                &TakeActionSuccess::new(order.clone())
            );
            return true;
        }

        sender.do_send(
            &TakeActionFailed::with_msg("Not Allowed!")
        );

        return false;
    }









    pub fn get_order_id(order: &Order) -> TypeID {
        let mut hasher = DefaultHasher::new();

        order.client_adr.hash(&mut hasher);
        order.restaurant_location.hash(&mut hasher); 
        // skip client_location, assumed not needed.

        hasher.finish()
    }
}

impl Actor for DeliveryCoordinator {
    type Context = Context<Self>; // This is the actor’s execution context

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Coordinator Delivery] Before starting/sending register ... wait for {} ms", TIMEOUT_HEARTBEAT);
        _ctx.spawn(

            // Initial wait to give some time to receive a heartbeat from a current leader If it exists.
            async {
                tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_HEARTBEAT)).await;
            }
            .into_actor(self)
            .map(|_, this, _| {
                // First check is to check wether to send broadcast register or not.
                // If heartbeat was received this would not be needed!
                if  this.should_do_initial_selection {
                    println!("[Coordinator Delivery] No leader heartbeat, send register broadcast, before assuming no leader, time out on {} ms", TIMEOUT_REGISTER);
                    this.manager.do_send_all(&RegisterDistributedNode::new(this.manager.address.clone()));
                    return true;
                }
                return false;
            }).then(|should_wait, this, _ctx|{
                async move {
                    if should_wait {
                        tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_REGISTER)).await;
                    }
                }.into_actor(this)
            }).map(|_, this, _ctx| {
                // If after all this no response was received, assume not leader is set and start election.
                if this.should_do_initial_selection {
                    println!("[Coordinator Delivery] Assuming no leader, start election");
                    this.should_do_initial_selection = false;
                    _ctx.address().do_send(RestartLeaderElection::new());
                }
            }),
        );
    }
}




impl Handler<ElectionMessage> for DeliveryCoordinator {
    //type Result = ();
    type Result = ();

    fn handle(&mut self, msg: ElectionMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] RECV ELECTION MESSAGE FROM {} {}", msg.address, msg.number);
        self.manager.handle_election(&msg);        
    }
}


impl Handler<AckMessage> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: AckMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] RECV ACK");

        self.manager.handle_ack(&msg); 
    }
}

impl Handler<NewLeaderMessage> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: NewLeaderMessage, _ctx: &mut Context<Self>) -> Self::Result {
        if self.manager.handle_new_leader(msg.address.clone()) {
            _ctx.address().do_send(VerifyLeaderIsAlive::new())
        }
    }
}

// Mensaje que se envia a si mismo.
impl Handler<RestartLeaderElection> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: RestartLeaderElection, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.send_election();

        let fut = async move {
            println!("[Coordinator Delivery] SENT ELECTION ... wait for timeout");
            tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_ELECTION)).await;
        };

        Box::pin(fut.into_actor(self)
            .map(|_, self_actor, _ctx| {
                let _received_ack = self_actor.manager.received_ack();
                
                if _received_ack {
                    return;
                }
                println!("[Coordinator Delivery] Setting self as leader ");
                self_actor.manager.set_self_leader();
                _ctx.address().do_send(NotifyAlive::new())
            })
        )

    }
}

impl Handler<NotifyAlive> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: NotifyAlive, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.send_heartbeat();

        Box::pin(
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(DELAY_HEARBEAT)).await;
        }.into_actor(self)
            .map(|_, self_actor, _ctx| {
                _ctx.address().do_send(NotifyAlive::new())
            })
        )

    }
}



impl Handler<VerifyLeaderIsAlive> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: VerifyLeaderIsAlive, _ctx: &mut Context<Self>) -> Self::Result {
        Box::pin(
        async move {
            //println!("VERIFY LEADER ALIVE IN {} ms", TIMEOUT_MESSAGE);
            tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_HEARTBEAT)).await;
            //tokio::time::sleep(std::time::Duration::from_millis(DELAY_HEARBEAT+TIMEOUT_MESSAGE)).await;
        }.into_actor(self)
            .map(|_, this, _ctx| {
                if this.manager.missed_heartbeat() > MAX_MISSED_HEARTBEAT {
                    this.manager.reset_leader();
                    _ctx.address().do_send(RestartLeaderElection::new());

                }  else{
                    _ctx.address().do_send(VerifyLeaderIsAlive::new());
                }
            })
        )

    }
}




// When the leader is setted, the leader periodically sends a heartbeat message.
// The manager handles that case. But ... there is also the case where the heartbeat reaches
// when a 'cluster' node is recovering after crash and a leader already exists.
impl Handler<LeaderHearbeat> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: LeaderHearbeat, _ctx: &mut Context<Self>) -> Self::Result {

        if self.manager.has_leader() {
            self.manager.handle_heartbeat(&msg);
        } else if self.should_do_initial_selection {
            // Set the flag to true since already asking for register. No need to do Election.
            self.should_do_initial_selection= false;

            // Still broadcasting since it works as a remainder that the node is back!
            self.manager.do_send_all(&RegisterDistributedNode::new(self.manager.address.clone()));
            
            //let mut sender = get_sender_for_addr(&msg.address);
            //sender.do_send(&RegisterDistributedNode::new(self.manager.address.clone()));
        }


    }
}





////
//// Coordinator specific sync handlers...
////

impl Handler<RegisterDistributedNode> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: RegisterDistributedNode, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.registered_node(&msg.address); // In case its unreachable
        
        if !self.manager.is_leader() {

            // Ignore if not the leader.
            return;
        }
        println!("[Coordinator Delivery] Received as leader  register distributed node. {}", msg.address);

        let mut sender = get_sender_for_addr(&msg.address);

        sender.do_send(&CoordinatorJoinState {
            leader: self.manager.leader_str(),

            deliveries: self.registered_deliveries.iter()
            .map(|(k, v)| RegisteredDeliveryEntry { delivery: k.clone(), state: v.clone() })
            .collect::<Vec<_>>(),
            orders: self.pending_orders.values().cloned().collect::<Vec<_>>()

        })
    }
}

impl Handler<CoordinatorJoinState> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: CoordinatorJoinState, _ctx: &mut Context<Self>) -> Self::Result {
        msg.orders.iter().for_each(|item| self.add_pending(item));

        msg.deliveries.iter().for_each(|item| {
            self.add_register(&item.delivery, item.state.clone());
        });

        self.show_status();


        match msg.leader {
            Some(leader) => {
                self.should_do_initial_selection = false;
                if self.manager.handle_new_leader(leader.clone()) {
                    _ctx.address().do_send(VerifyLeaderIsAlive::new())
                }
            },
            _=>{}
        };

    }
}




impl Handler<ForwardNewOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardNewOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] Received Forward New Order created {:?}", msg.order);
        self.add_pending(&msg.order);
    }
}



impl Handler<ForwardNewDelivery> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardNewDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        //self.manager.registered_node(&msg.coord_address); // In case its unreachable
        println!("[Coordinator Delivery] Received Forward New Delivery registered {}", msg.delivery_addr);
        self.add_register(&msg.delivery_addr, DeliveryState::new(None));
    }
}


impl Handler<ForwardFinishedOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardFinishedOrder, _ctx: &mut Context<Self>) -> Self::Result {
        //self.manager.registered_node(&msg.coord_address); // In case its unreachable
        println!("[Coordinator Delivery] Received Forward Finished deliverie {} finished {:?}", msg.delivery_addr, msg.order);
        self.finish_order(&msg.delivery_addr, &msg.order);

    }
}




impl Handler<ForwardTakeOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardTakeOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.is_leader() {
            if self.manager.has_leader() {
                println!("[Coordinator Delivery] Received Forward Take order but not the leader! forward, the forward!! delivery: {:?}", msg.delivery_addr);
                // Forward/gossip order take to leader. And the leader does the work!
                self.manager.do_send_leader(&msg);
                return;
            }
            println!("[Coordinator Delivery] Received Forward Take order but no leader is set, ignore!");
            return;
        }

        if self.handle_take_order(&msg.delivery_addr, &msg.order) {

            // Notify taken order to the rest!
            self.manager.do_send_all(&NotifyTakenOrder::new(&msg.delivery_addr, &msg.order));

            // Mock add new order!            
            self.count_act+=1;
            _ctx.address().do_send(DispatchOrder ::new(
                Order::new(&"127.0.0.1:10000".to_string(), (self.count_act,self.count_act), (3,3))
                ));
        }
    }
}


impl Handler<NotifyTakenOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: NotifyTakenOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] Received Confirmation Taken order deliver: {} !", msg.delivery_addr);
        self.register_taken_order(&msg.delivery_addr, &msg.order);        
    }
}







