use actix::prelude::*;

use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use std::collections::HashMap;

use crate::common::distributed_manager::DistributedManager;
use crate::common::distributed_messages::*;

use crate::common::signal_messages::*;
use crate::repartidor::messages::*;
use crate::repartidor::sync_messages::*;

use crate::actors::comensal::Notificar;
use crate::common::estado_del_pedido::EstadoDelPedido::Cancelado;
use crate::common::estado_del_pedido::EstadoDelPedido::Entregado;
use crate::common::estado_del_pedido::EstadoDelPedido::EnCamino;
use crate::wrappers::cluster_sender::ClusterSender;

use crate::wrappers::business_logic::should_do_something;

const DELAY_CLEAN_DELIVERIES: u64 = 1500;
const SEND_MSG_TO_DELIVERY_AFTER: usize = 2;
const ASSUME_DEAD_AFTER: usize = 4;

const DELAY_HEARBEAT: u64 = 1000;
const TIMEOUT_MESSAGE: u64 = 300;

pub const TIMEOUT_ELECTION: u64 = TIMEOUT_MESSAGE;

pub const TIMEOUT_HEARTBEAT: u64 = DELAY_HEARBEAT + TIMEOUT_MESSAGE;

const TIMEOUT_REGISTER: u64 = 2 * TIMEOUT_MESSAGE;

pub const TIMEOUT_MESSAGE_TESTING: u64 = 100;

const MAX_MISSED_HEARTBEAT: usize = 4;

type TypeID = u64;

#[derive(Debug)]
pub(in crate::repartidor) struct DeliveryStatus {
    pub(in crate::repartidor) state: DeliveryState,
    pub(in crate::repartidor) checks_without_action: usize,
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

// Define the actor
pub struct DeliveryCoordinator {
    pub(in crate::repartidor) registered_deliveries: HashMap<String, DeliveryStatus>,

    //pending_orders_indexs: HashMap<TypeID, usize>,
    pub(in crate::repartidor) pending_orders: HashMap<TypeID, Order>, //Vec<Order>,

    pub(in crate::repartidor) manager: DistributedManager,
    pub(in crate::repartidor) sender_comensals: ClusterSender,

    should_do_initial_selection: bool,
}

impl DeliveryCoordinator {
    pub fn new(manager: DistributedManager, sender_comensals: ClusterSender) -> Self {
        DeliveryCoordinator {
            registered_deliveries: HashMap::new(),
            pending_orders: HashMap::new(),
            manager,
            should_do_initial_selection: true,
            sender_comensals: sender_comensals
        }
    }

    pub fn show_status(&self) {
        #[cfg(feature = "verbose")]
        println!(
            "[Coordinator Delivery] STATUS:\n\ndelivering:{:?}\n\npending orders:{:?}",
            self.registered_deliveries, self.pending_orders
        );
    }

    pub(in crate::repartidor) fn add_register(
        &mut self,
        delivery_addr: &String,
        state: DeliveryState,
    ) {
        self.registered_deliveries.insert(
            delivery_addr.to_string(),
            DeliveryStatus {
                state,
                checks_without_action: 0,
            },
        );
    }

    // Lets not check, just override! Since its supposed to be from the leader!
    pub(in crate::repartidor) fn register_taken_order(
        &mut self,
        delivery_adr: &String,
        order: &Order,
    ) {
        let id = DeliveryCoordinator::get_order_id(order);
        let _ = self.pending_orders.remove(&id);
        println!(
            "[Coordinator Delivery] Registered TAKEN order {:?} by {}",
            order, delivery_adr
        );

        self.registered_deliveries.insert(
            delivery_adr.to_string(),
            DeliveryStatus {
                state: DeliveryState::new(Some(order.clone())),
                checks_without_action: 0,
            },
        );
    }

    pub(in crate::repartidor) fn new_register(
        &mut self,
        delivery_addr: &String,
    ) -> Option<DeliveryState> {
        match self.registered_deliveries.entry(delivery_addr.to_string()) {
            std::collections::hash_map::Entry::Occupied(entry) => Some(entry.get().state.clone()),

            std::collections::hash_map::Entry::Vacant(entry) => {
                println!(
                    "[Coordinator Delivery] Not registered delivery {}, adding.",
                    delivery_addr
                );
                entry.insert(DeliveryStatus {
                    state: DeliveryState::new(None),
                    checks_without_action: 0,
                });

                None
            }
        }
    }

    pub(in crate::repartidor) fn add_pending(&mut self, order: &Order) {
        self.pending_orders
            .insert(DeliveryCoordinator::get_order_id(order), order.clone());
    }

    pub(in crate::repartidor) fn finish_order(
        &mut self,
        delivery_adr: &String,
        order: &Order,
    ) -> bool {
        match self.registered_deliveries.get_mut(delivery_adr) {
            Some(status) => {
                // Check If order is the order!
                match &status.state.active_order {
                    Some(saved_order) => {
                        let id = DeliveryCoordinator::get_order_id(order);
                        let id_saved = DeliveryCoordinator::get_order_id(saved_order);

                        if id_saved == id {
                            self.sender_comensals.do_send_to(
                                &saved_order.client_adr,
                                &Notificar {
                                    nuevo_estado_del_pedido: Entregado,
                                },
                            );

                            status.clear_active_order();

                            return true;
                        }
                        false
                    }
                    None => false,
                }
            }
            None => false,
        }
    }

    fn validate_pending_order(&self, order: &Order) -> Option<TypeID> {
        let id = DeliveryCoordinator::get_order_id(order);
        if self.pending_orders.contains_key(&id) {
            if should_do_something() {
                return Some(id);
            }
            println!("[Coordinator Delivery] Randomly/Or not ... blocked TAKE!?");
            return None;
        }
        println!("[Coordinator Delivery] Order not found in pending orders");
        None
    }

    fn pop_delivery_state(&mut self, delivery_adr: &String) -> Option<Option<Order>> {
        match self.registered_deliveries.remove(delivery_adr) {
            Some(status) => Some(status.state.active_order),
            None => None,
        }
    }

    fn remove_delivery_state(&mut self, delivery_adr: &String) -> bool {
        self.registered_deliveries.remove(delivery_adr).is_some()
    }

    fn check_delivery_state(&mut self, delivery_adr: &String) -> Option<DeliveryState> {
        match self.registered_deliveries.entry(delivery_adr.to_string()) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.get_mut().reset_checks();
                Some(entry.get().state.clone())
            }
            _ => None,
        }
    }

    pub(in crate::repartidor) fn notify_deliveries_new_order(&self, order: &Order) {
        let msg = NotifyPendingOrder::new(order);
        self.registered_deliveries
            .iter()
            .for_each(|(addr, status)| {
                if status.state.active_order.is_none() {
                    self.manager.do_send_to_external(addr, &msg);
                }
            });
    }

    pub(in crate::repartidor) fn handle_take_order(
        &mut self,
        delivery_adr: &String,
        order: &Order,
    ) -> bool {
        let id;
        match self.validate_pending_order(order) {
            Some(vl) => {
                id = vl;
            }
            None => {
                self.manager.do_send_to_external(
                    delivery_adr,
                    &TakeActionFailed::with_msg(ERROR_ALREADY_TAKEN),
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
                        self.manager.do_send_to_external(
                            delivery_adr,
                            &TakeActionFailed::with_msg(ERROR_HAS_ACTIVE_ORDER),
                        );
                        false
                    }
                    _ => {
                        // Check no active order is in place.

                        let _ = self.pending_orders.remove(&id);
                        entry.get_mut().set_active_order(order);

                        self.manager.do_send_to_external(
                            delivery_adr,
                            &TakeActionSuccess::new(order.clone()),
                        );
                        true
                    }
                }
            }
            _ => {
                // Handle/notify not registered? / add it? who knows! for now just ignore it
                println!(
                    "[Coordinator Delivery] Received Take order from unregistered Delivery! {}",
                    delivery_adr
                );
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

    fn started(&mut self, _ctx: &mut Self::Context) {}

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        self.manager.notify_stop();
    }
}

impl Handler<StopActor> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, _msg: StopActor, _ctx: &mut Context<Self>) -> Self::Result {
        _ctx.stop();
    }
}

impl Handler<StartActor> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;
    fn handle(&mut self, _msg: StartActor, _ctx: &mut Context<Self>) -> Self::Result {
        let _name = self.manager.address.clone();
        // Initial wait to give some time to receive a heartbeat from a current leader If it exists.
        let testing = _msg.testing;

        Box::pin(
            async move {
                if !testing {
                    println!(
                        "[Coordinator Delivery] Before starting/sending register ... wait for {} ms",
                        TIMEOUT_HEARTBEAT
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_HEARTBEAT)).await;
                }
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
                false
            }).then(move |should_wait, this, _|{
                async move {
                    if should_wait {
                        if testing {
                            tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_MESSAGE_TESTING)).await;
                        } else {
                            tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_REGISTER)).await;

                        }
                    }
                }.into_actor(this)
            }).map(|_, this, ctx| {
                // If after all this no response was received, assume not leader is set and start election.
                if this.should_do_initial_selection {
                    println!("[Coordinator Delivery] Assuming no leader, start election");
                    this.should_do_initial_selection = false;
                    ctx.address().do_send(RestartLeaderElection::new());
                }
            }))
    }
}

impl Handler<ElectionMessage> for DeliveryCoordinator {
    //type Result = ();
    type Result = ();

    fn handle(&mut self, msg: ElectionMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Coordinator Delivery] RECV ELECTION MESSAGE FROM {} {}",
            msg.address, msg.number
        );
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

    fn handle(&mut self, msg: NewLeaderMessage, ctx: &mut Context<Self>) -> Self::Result {
        if self.manager.handle_new_leader(msg.address.clone()) {
            ctx.address().do_send(VerifyLeaderIsAlive::new())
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
            }
            .into_actor(self)
            .map(|_, this, ctx| {
                if this.manager.missed_heartbeat() > MAX_MISSED_HEARTBEAT {
                    this.manager.reset_leader();
                    ctx.address().do_send(RestartLeaderElection::new());
                } else {
                    ctx.address().do_send(VerifyLeaderIsAlive::new());
                }
            }),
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
            self.should_do_initial_selection = false;

            // Still broadcasting since it works as a remainder that the node is back!
            self.manager
                .do_send_all(&RegisterDistributedNode::new(self.manager.address.clone()));
        }
    }
}

///
/// Coordinator specific sync handlers...
///

impl Handler<RegisterDistributedNode> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: RegisterDistributedNode, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.registered_node(&msg.address); // In case its unreachable

        if !self.manager.is_leader() {
            // Ignore if not the leader.
            return;
        }
        println!(
            "[Coordinator Delivery] Received as leader  register distributed node. {}",
            msg.address
        );

        self.manager.do_send_to_internal(
            &msg.address,
            &CoordinatorJoinState {
                leader: self.manager.leader_str(),

                deliveries: self
                    .registered_deliveries
                    .iter()
                    .map(|(k, v)| RegisteredDeliveryEntry {
                        delivery: k.clone(),
                        state: v.state.clone(),
                    })
                    .collect::<Vec<_>>(),
                orders: self.pending_orders.values().cloned().collect::<Vec<_>>(),
            },
        );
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

        if let Some(leader) = msg.leader {
            self.should_do_initial_selection = false;
            if self.manager.handle_new_leader(leader.clone()) {
                _ctx.address().do_send(VerifyLeaderIsAlive::new())
            }
        };
    }
}

impl Handler<ForwardNewOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardNewOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Coordinator Delivery] Received Forward New Order created {:?}",
            msg.order
        );

        self.add_pending(&msg.order);
    }
}

impl Handler<ForwardNewDelivery> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardNewDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        //self.manager.registered_node(&msg.coord_address); // In case its unreachable
        println!(
            "[Coordinator Delivery] Received Forward New Delivery registered {}",
            msg.delivery_addr
        );
        self.add_register(&msg.delivery_addr, DeliveryState::new(None));
    }
}

impl Handler<ForwardFinishedOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardFinishedOrder, _ctx: &mut Context<Self>) -> Self::Result {
        //self.manager.registered_node(&msg.coord_address); // In case its unreachable
        println!(
            "[Coordinator Delivery] Received Forward Finished deliverie {} finished {:?}",
            msg.delivery_addr, msg.order
        );
        self.finish_order(&msg.delivery_addr, &msg.order);
    }
}

impl Handler<ForwardTakeOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: ForwardTakeOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.is_leader() {
            if self.manager.has_leader() {
                println!(
                    "[Coordinator Delivery] Received Forward Take order but not the leader! forward, the forward!! delivery: {:?}",
                    msg.delivery_addr
                );
                // Forward/gossip order take to leader. And the leader does the work!
                self.manager.do_send_leader(&msg);
                return;
            }
            println!(
                "[Coordinator Delivery] Received Forward Take order but no leader is set, ignore!"
            );
            return;
        }

        if self.handle_take_order(&msg.delivery_addr, &msg.order) {
            // Notify taken order to the rest!
            self.sender_comensals.do_send_to(
                &msg.order.client_adr,
                &Notificar {
                    nuevo_estado_del_pedido: EnCamino,
                },
            );

            self.manager
                .do_send_all(&NotifyTakenOrder::new(&msg.delivery_addr, &msg.order));
        }
    }
}

impl Handler<NotifyTakenOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: NotifyTakenOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Coordinator Delivery] Received Confirmation Taken order deliver: {} !",
            msg.delivery_addr
        );
        self.register_taken_order(&msg.delivery_addr, &msg.order);
    }
}

impl Handler<NotifyDeliveryWasRemoved> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: NotifyDeliveryWasRemoved, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Coordinator Delivery] Received Delivery {} was removed!",
            msg.delivery_addr
        );
        self.remove_delivery_state(&msg.delivery_addr);
    }
}

/// Leader election
/// and periodic actions a leader would do
#[derive(Message)]
#[rtype(result = "()")]
pub struct CleanDeadDeliveries;

impl Default for CleanDeadDeliveries {
    fn default() -> Self {
        Self::new()
    }
}

impl CleanDeadDeliveries {
    pub fn new() -> Self {
        CleanDeadDeliveries {}
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CleanupDelivery {
    delivery_addr: String,
}

impl CleanupDelivery {
    pub fn new(addr: &String) -> Self {
        CleanupDelivery {
            delivery_addr: addr.to_string(),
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

        Box::pin(fut.into_actor(self).map(|_, self_actor, _ctx| {
            let _received_ack = self_actor.manager.received_ack();

            if _received_ack {
                return;
            }
            println!("[Coordinator Delivery] Setting self as leader ");
            self_actor.manager.set_self_leader();
            _ctx.address().do_send(NotifyAlive::new());
            _ctx.address().do_send(CleanDeadDeliveries::new());
        }))
    }
}

impl Handler<NotifyAlive> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: NotifyAlive, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.send_heartbeat();

        Box::pin(
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(DELAY_HEARBEAT)).await;
            }
            .into_actor(self)
            .map(|_, _, _ctx| _ctx.address().do_send(NotifyAlive::new())),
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
            println!(
                "[Coordinator Delivery] Received DeliveryAliveResponse but no leader is set, ignore!"
            );
            return;
        }

        match self.check_delivery_state(&msg.delivery_addr) {
            Some(state) => {
                if !msg.refresh {
                    return;
                }
                println!(
                    "[Coordinator Delivery] Delivery asked for a refresh {}! Has active order? {} pending len: {}",
                    msg.delivery_addr,
                    state.active_order.is_some(),
                    self.pending_orders.len()
                );

                if state.active_order.is_some() {
                    self.manager.do_send_to_external(
                        &msg.delivery_addr,
                        &PreviousDeliveryState::new(state),
                    );
                } else {
                    self.manager.do_send_to_external(
                        &msg.delivery_addr,
                        &ListActiveOrders::new(self.pending_orders.values().cloned().collect()),
                    );
                }
            }

            None => {
                println!(
                    "[Coordinator Delivery] Received DeliveryAliveResponse from non registered delivery! {}",
                    msg.delivery_addr
                );
            }
        };
    }
}

impl Handler<CleanupDelivery> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, _msg: CleanupDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.is_leader() {
            return;
        }

        match self.pop_delivery_state(&_msg.delivery_addr) {
            Some(active_order) => {
                println!(
                    "[Coordinator Delivery] Cleaned up delivery {} ",
                    _msg.delivery_addr
                );
                self.manager
                    .do_send_all(&NotifyDeliveryWasRemoved::new(&_msg.delivery_addr));

                match active_order {
                    Some(order) => {
                        self.sender_comensals.do_send_to(
                            &order.client_adr,
                            &Notificar {
                                nuevo_estado_del_pedido: Cancelado,
                            },
                        );
                    }
                    _ => {}
                }
            }
            _ => {}
        };
    }
}

impl Handler<CleanDeadDeliveries> for DeliveryCoordinator {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: CleanDeadDeliveries, ctx: &mut Context<Self>) -> Self::Result {
        //println!("[Coordinator Delivery] As leader check deliveries are still alive! ");

        self.registered_deliveries
            .iter_mut()
            .for_each(|(addr, status)| {
                if status.checks_without_action >= ASSUME_DEAD_AFTER {
                    ctx.address().do_send(CleanupDelivery::new(addr));
                    return;
                }
                if status.checks_without_action >= SEND_MSG_TO_DELIVERY_AFTER {
                    #[cfg(feature = "verbose")]
                    println!(
                        "[Coordinator Delivery] Send alive check {} without actions {}",
                        addr, status.checks_without_action
                    );

                    self.manager.do_send_to_external(
                        addr,
                        &DeliveryAliveCheck::new(status.state.active_order.is_some()),
                    );
                }

                status.checks_without_action += 1;
            });

        Box::pin(
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(DELAY_CLEAN_DELIVERIES)).await;
            }
            .into_actor(self)
            .map(|_, _, ctx| ctx.address().do_send(CleanDeadDeliveries::new())),
        )
    }
}
