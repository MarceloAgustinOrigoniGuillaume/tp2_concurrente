use actix::prelude::*;

use std::collections::HashMap;
use serde::{Serialize, Deserialize};



use crate::repartidor::messages::*;
use crate::repartidor::distributed_messages::*;
use crate::repartidor::sync_messages::*;

use crate::repartidor::distributed_manager::DistributedManager;

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::hash::Hash;

use rand::Rng;

use crate::net::tcp_sending::TcpSender;
use crate::net::redirector::Redirector;


const DELAY_CLEAN_DELIVERIES:u64 = 1500;
const SEND_MSG_TO_DELIVERY_AFTER:usize = 2;
const ASSUME_DEAD_AFTER:usize = 4;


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


#[derive(Debug)]
struct DeliveryStatus {
    pub state: DeliveryState,
    pub checks_without_action: usize
}


impl DeliveryStatus {
    pub fn reset_checks(&mut self) {
        self.checks_without_action = 0;
    }

    pub fn set_active_order(&mut self, order: &Order) {
        self.state.active_order = Some(order.clone());
        self.checks_without_action = 0;
    }
    pub fn clear_active_order(&mut self) {
        self.state.active_order = None;
        self.checks_without_action = 0;
    }
}



fn mock_data(res: &mut DeliveryCoordinator){
    

    let client_adr = "127.0.0.1:5000".to_string();
    res.add_pending(&Order::new(&client_adr, (0,0), (2,2)));
    res.add_pending(&Order::new(&client_adr, (0,0), (3,3)));
}


// Define the actor
pub struct DeliveryCoordinator {
    pub (in crate::repartidor) registered_deliveries: HashMap<String, DeliveryStatus>,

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
        self.registered_deliveries.insert(delivery_addr.to_string(), 
            DeliveryStatus{
                state: state,
                checks_without_action: 0
            });
    }

    // Lets not check, just override! Since its supposed to be from the leader!
    pub (in crate::repartidor) fn register_taken_order(&mut self, delivery_adr: &String, order : &Order){
        let id = DeliveryCoordinator::get_order_id(order);
        let _ = self.pending_orders.remove(&id);
        println!("[Coordinator Delivery] Registered TAKEN order {:?} by {}",order, delivery_adr);

        self.registered_deliveries.insert(delivery_adr.to_string(), 
            DeliveryStatus {
                state: DeliveryState::new(Some(order.clone())),
                checks_without_action: 0
            });
    }



    pub (in crate::repartidor) fn new_register(&mut self, delivery_addr: &String) -> Option<DeliveryState>{
            match self.registered_deliveries.entry(delivery_addr.to_string()) {
                std::collections::hash_map::Entry::Occupied(entry) => {
                    Some(entry.get().state.clone())
                },

                std::collections::hash_map::Entry::Vacant(entry) => {
                    println!("[Coordinator Delivery] Not registered delivery {}, adding.", delivery_addr);
                    entry.insert(DeliveryStatus{
                        state: DeliveryState::new(None),
                        checks_without_action: 0
                    });

                    None
                }
            }
    }





    pub (in crate::repartidor) fn should_block()->bool{
        let mut rng = rand::thread_rng();

        let allow: bool = rng.r#gen(); // randomly true or false

        allow
    }

    pub (in crate::repartidor) fn add_pending(&mut self, order : &Order){

        self.pending_orders.insert(DeliveryCoordinator::get_order_id(order), order.clone());
    }

    pub (in crate::repartidor) fn finish_order(&mut self, delivery_adr: &String, order : &Order) -> bool{
        
        match self.registered_deliveries.get_mut(delivery_adr) {
            Some(status) => {
                // Check If order is the order!
                match &status.state.active_order {
                    Some(saved_order) => {
                        let id = DeliveryCoordinator::get_order_id(order);
                        let id_saved = DeliveryCoordinator::get_order_id(&saved_order);

                        if id_saved == id{

                            status.clear_active_order();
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


    fn validate_pending_order(&self, order : &Order) -> Option<TypeID>{
        let id = DeliveryCoordinator::get_order_id(order);
        if self.pending_orders.contains_key(&id) {
            if DeliveryCoordinator::should_block(){
                println!("[Coordinator Delivery] Randomly blocked TAKE!?");
                return None
            }
            return Some(id);
        }    
        println!("[Coordinator Delivery] Order not found in pending orders");
        None
    }

    fn remove_delivery_state(&mut self, delivery_adr: &String)-> bool{
        return self.registered_deliveries.remove(delivery_adr).is_some()
    }

    fn check_delivery_state(&mut self, delivery_adr: &String)-> Option<DeliveryState>{
        match self.registered_deliveries.entry(delivery_adr.to_string()) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.get_mut().reset_checks();   
                Some(entry.get().state.clone())
            }
            _ =>{
                None
            }
        }
    }

    pub (in crate::repartidor) fn notify_deliveries_new_order(&self, order: &Order){
        let msg = NotifyPendingOrder::new(order);
        self.registered_deliveries.iter().for_each(|(addr, status)|{
            if status.state.active_order.is_none() {
                let mut sender = get_sender_for_addr(&addr);
                sender.do_send(&msg);
            }
        });
    }

    pub (in crate::repartidor) fn handle_take_order(&mut self, delivery_adr: &String, order : &Order) -> bool{
        let mut sender = get_sender_for_addr(delivery_adr);

        let id;
        match self.validate_pending_order(order) {
            Some(vl)=>{id = vl;},
            None=>{
                sender.do_send(
                    &TakeActionFailed::with_msg(ERROR_ALREADY_TAKEN)
                );
                return false;
            }
        }


        // Check no active order is in place.
        match self.registered_deliveries.entry(delivery_adr.to_string()) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                
                match entry.get().state.active_order {
                    Some(_) => {
                        entry.get_mut().reset_checks();
                        sender.do_send(
                            &TakeActionFailed::with_msg(ERROR_HAS_ACTIVE_ORDER)
                        );
                        false
                    }, 
                    _=>{

                        // Check no active order is in place.

                        let _ = self.pending_orders.remove(&id);
                        entry.get_mut().set_active_order(order); 

                        sender.do_send(
                            &TakeActionSuccess::new(order.clone())
                        );
                        true
                    }
                }
            },
            _=>{
                // Handle/notify not registered? / add it? who knows! for now just ignore it
                println!("[Coordinator Delivery] Received Take order from unregistered Delivery! {}", delivery_adr);
                false
            }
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

// Mensajes que se envia a si mismo.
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
            .map(|(k, v)| RegisteredDeliveryEntry { delivery: k.clone(), state: v.state.clone() })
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

impl Handler<NotifyDeliveryWasRemoved> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: NotifyDeliveryWasRemoved, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] Received Delivery {} was removed!", msg.delivery_addr);
        self.remove_delivery_state(&msg.delivery_addr);        
    }
}








//// Leader election
//// and periodic actions a leader would do
#[derive(Message)]
#[rtype(result = "()")]
pub struct CleanDeadDeliveries;

impl CleanDeadDeliveries  {
    pub fn new() -> Self {
        CleanDeadDeliveries  {
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CleanupDelivery{
    delivery_addr: String
}

impl CleanupDelivery  {
    pub fn new(addr: &String) -> Self {
        CleanupDelivery  {
            delivery_addr: addr.to_string()
        }
    }
}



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
                _ctx.address().do_send(NotifyAlive::new());
                _ctx.address().do_send(CleanDeadDeliveries::new());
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


impl Handler<DeliveryAliveResponse> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: DeliveryAliveResponse, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.is_leader() {
            if self.manager.has_leader() {
                // Forward/gossip order take to leader. And the leader does the work!
                self.manager.do_send_leader(&msg);
                return;
            }
            println!("[Coordinator Delivery] Received DeliveryAliveResponse but no leader is set, ignore!");
            return;
        }

        match self.check_delivery_state(&msg.delivery_addr) {
            Some(state) =>{

                if !msg.refresh {
                    return;
                }
                println!("[Coordinator Delivery] Delivery asked for a refresh {}! Has active order? {} pending len: {}"
                    , msg.delivery_addr, state.active_order.is_some(), self.pending_orders.len());

                let mut sender = get_sender_for_addr(&msg.delivery_addr);
                
                if state.active_order.is_some() {
                    sender.do_send(&PreviousDeliveryState::new(state));                        
                } else{
                    sender.do_send(
                        &ListActiveOrders::new(self.pending_orders.values().cloned().collect()));                        
                }
            }

            None =>{
                println!("[Coordinator Delivery] Received DeliveryAliveResponse from non registered delivery! {}", msg.delivery_addr);
            }
        };

    }
}
















impl Handler<CleanupDelivery> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, _msg: CleanupDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        if self.manager.is_leader() && self.remove_delivery_state(&_msg.delivery_addr){
            println!("[Coordinator Delivery] Cleaned up delivery {} ", _msg.delivery_addr);
            self.manager.do_send_all(&NotifyDeliveryWasRemoved::new(&_msg.delivery_addr));
        }
    }
}

impl Handler<CleanDeadDeliveries> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: CleanDeadDeliveries, _ctx: &mut Context<Self>) -> Self::Result {
        //println!("[Coordinator Delivery] As leader check deliveries are still alive! ");

        self.registered_deliveries.iter_mut().for_each(|(addr, status)|{

            if status.checks_without_action >= ASSUME_DEAD_AFTER {
                _ctx.address().do_send(CleanupDelivery::new(&addr));
                return;
            }
            if status.checks_without_action >=SEND_MSG_TO_DELIVERY_AFTER {

                println!("[Coordinator Delivery] Send alive check {} without actions {}", addr, status.checks_without_action);
                let mut sender = get_sender_for_addr(&addr);
                sender.do_send(&DeliveryAliveCheck::new(status.state.active_order.is_some()));


            }


            status.checks_without_action+=1;
        });

        Box::pin(
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(DELAY_CLEAN_DELIVERIES)).await;
        }.into_actor(self)
            .map(|_, self_actor, _ctx| {
                _ctx.address().do_send(CleanDeadDeliveries::new())
            })
        )

    }
}

