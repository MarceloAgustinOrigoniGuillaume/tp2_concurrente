//use crate::testing::actor_messages::*;
//use crate::common::signal_messages::*;

use actix::prelude::{Actor, Addr, Handler};

use crate::wrappers::cluster_sender;
use crate::wrappers::distributed_cluster_sender::DistributedClusterSender;

use crate::configs::DistributedNodeSpec;
use crate::deserial::resolver::*;
//use crate::common::distributed_manager::DistributedManager;
//use crate::common::distributed_messages::*;

use crate::repartidor::coordinator::DeliveryCoordinator;

use crate::testing::actor_builder::*;
use crate::testing::message_tracker::MessageTracker;


use crate::repartidor::messages::*;
use crate::repartidor::sync_messages::*;

use crate::actors::restaurante::*;
use crate::actors::gateway_de_pago::*;


use crate::actors::comensal::Comensal;
use crate::actors::registro_restaurantes::RegistroRestaurantes;
use crate::actors::nodo_backup::NodoBackup;

///
/// Restaurant Builder creation
///
pub fn get_simple_restaurant_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<Restaurante>{
    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<RestaurarEstado>();

    resolver.add_message::<PedidosDisponibles>();
    resolver.add_message::<NuevoPedido>();
    resolver.add_message::<ProcesarPedido>();
    resolver.add_message::<AceptarPago>();
    resolver.add_message::<RechazarPago>();


    ActorBuilder::new(tracker, resolver)
}

///
/// Restaurante creation
///

pub fn recreate_restaurant(
                 index:usize,
                 actor: &mut NamedActor<Restaurante>,
                 builder: &mut ActorBuilder<Restaurante>,
                 builder_gateway: &mut ActorBuilder<GatewayDePago>,
                 builder_coordinators: &mut ActorBuilder<DeliveryCoordinator>,
                 builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
                 builder_backups: &mut ActorBuilder<NodoBackup>,
                 builder_comensals: &mut ActorBuilder<Comensal>,
                 ) -> Result<(), bool>{


    let gateway_redirector = builder_gateway.clone_redirector();
    let coordinator_redirector = builder_coordinators.clone_redirector();
    let registros_redirector = builder_registros_restaurantes.clone_redirector();
    let backups_redirector = builder_backups.clone_redirector();
    let comensal_redirector = builder_comensals.clone_redirector();

    let name = actor.name.clone();
    let pos: i32 = index.try_into().unwrap();

    builder.recreate_actor(actor, |endnotifier| {
        let sender_gateway = cluster_sender::ClusterSender::new_mock(&name, gateway_redirector.clone(), None);
        let sender_coordinator = cluster_sender::ClusterSender::new_mock(&name, coordinator_redirector.clone(), None);

        let sender_backup = cluster_sender::ClusterSender::new_mock(&name, backups_redirector.clone() , Some(endnotifier));

        let sender_registros = cluster_sender::ClusterSender::new_mock(&name, registros_redirector.clone(), None);
        let sender_ip = cluster_sender::ClusterSender::new_mock(&name, comensal_redirector.clone(), None);


        let pos: i32 = index.try_into().unwrap();
        Restaurante::new(
            name.clone(),
            (pos, pos),
            vec![1, 2, 3],
            sender_registros,
            sender_backup,
            sender_coordinator,
            sender_gateway,
            sender_ip,
        )
        .start()
    })
}


pub fn generate_restaurants_actors(
                 restaurants: &Vec<String>,
                 builder: &mut ActorBuilder<Restaurante>,
                 builder_gateway: &mut ActorBuilder<GatewayDePago>,
                 builder_coordinators: &mut ActorBuilder<DeliveryCoordinator>,
                 builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
                 builder_backups: &mut ActorBuilder<NodoBackup>,
                 builder_comensals: &mut ActorBuilder<Comensal>,
                 ) -> Result<Vec<NamedActor<Restaurante>>, bool>{

    let gateway_redirector = builder_gateway.clone_redirector();
    let coordinator_redirector = builder_coordinators.clone_redirector();
    let registros_redirector = builder_registros_restaurantes.clone_redirector();
    let backups_redirector = builder_backups.clone_redirector();
    let comensal_redirector = builder_comensals.clone_redirector();

    builder.gen_actors_str(|index, name, endnotifier| {
        let sender_gateway = cluster_sender::ClusterSender::new_mock(&name, gateway_redirector.clone(), None);
        let sender_coordinator = cluster_sender::ClusterSender::new_mock(&name, coordinator_redirector.clone(), None);

        let sender_backup = cluster_sender::ClusterSender::new_mock(&name, backups_redirector.clone() , Some(endnotifier));

        let sender_registros = cluster_sender::ClusterSender::new_mock(&name, registros_redirector.clone(), None);
        let sender_ip = cluster_sender::ClusterSender::new_mock(&name, comensal_redirector.clone(), None);


        let pos: i32 = index.try_into().unwrap();
        Restaurante::new(
            name.clone(),
            (pos, pos),
            vec![1, 2, 3],
            sender_registros,
            sender_backup,
            sender_coordinator,
            sender_gateway,
            sender_ip,
        )
        .start()
    }, restaurants)
}




pub fn generate_n_restaurant_actors(
                 count:usize,
                 builder: &mut ActorBuilder<Restaurante>,
                 builder_gateway: &mut ActorBuilder<GatewayDePago>,
                 builder_coordinators: &mut ActorBuilder<DeliveryCoordinator>,
                 builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
                 builder_backups: &mut ActorBuilder<NodoBackup>,
                 builder_comensals: &mut ActorBuilder<Comensal>,

                 ) -> Result<Vec<NamedActor<Restaurante>>, bool> {
    let mut names= vec![];

    for i in 1..(count+1) {
        names.push(format!("Restaurante-{}", i));
    }

    generate_restaurants_actors(&names, builder,
     builder_gateway, builder_coordinators, builder_registros_restaurantes, builder_backups, builder_comensals)
}





///
/// GateWay
///

///
/// Restaurant Builder creation
///
pub fn get_simple_gateway_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<GatewayDePago> {
    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<SolicitarPago>();
    resolver.add_message::<ProcesarPago>();
    resolver.add_message::<Commit>();
    resolver.add_message::<Deny>();

    ActorBuilder::new(tracker, resolver)
}

///
/// Restaurante creation
///

pub fn recreate_gateway(
                 index:usize,
                 actor: &mut NamedActor<GatewayDePago>,
                 builder: &mut ActorBuilder<GatewayDePago>,
                 builder_restaurantes: &mut ActorBuilder<Restaurante>, // Mejor q sea especifico a restaurantes? Y no mensajes comensal
                 _builder_comensals: &mut ActorBuilder<Comensal>,
                 builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
                 ) -> Result<(), bool>{


    //let gateway_redirector = builder.clone_redirector();
    let restaurant_redirector = builder_restaurantes.clone_redirector();
    let registros_redirector = builder_registros_restaurantes.clone_redirector();
    //let comensal_redirector = builder_comensals.clone_redirector();



    let name = actor.name.clone();

    builder.recreate_actor(actor, |endnotifier| {
        //let sender_gateway = cluster_sender::ClusterSender::new_mock(&name, gateway_redirector.clone(), Some(endnotifier));
        let sender_registros_restaurantes = cluster_sender::ClusterSender::new_mock(&name, 
                registros_redirector.clone(), Some(endnotifier));
        let sender_ip_restaurant = cluster_sender::ClusterSender::new_mock(&name, restaurant_redirector.clone(), None);

        GatewayDePago::new(
            name.clone(),
            sender_registros_restaurantes,
            sender_ip_restaurant,
        )
        .start()
    })
}


pub fn generate_gateway_actors(
                 gateways: &Vec<String>,
                 builder: &mut ActorBuilder<GatewayDePago>,
                 builder_restaurantes: &mut ActorBuilder<Restaurante>, // Mejor q sea especifico a restaurantes? Y no mensajes comensal
                 builder_comensals: &mut ActorBuilder<Comensal>,
                 builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
                 ) -> Result<Vec<NamedActor<GatewayDePago>>, bool>{

    //let gateway_redirector = builder.clone_redirector();
    let restaurant_redirector = builder_restaurantes.clone_redirector();
    let registros_redirector = builder_registros_restaurantes.clone_redirector();

    builder.gen_actors_str(|index, name, endnotifier| {
        //let sender_gateway = cluster_sender::ClusterSender::new_mock(&name, gateway_redirector.clone(), Some(endnotifier));
        let sender_registros_restaurantes = cluster_sender::ClusterSender::new_mock(&name,registros_redirector.clone()
                                                                            , Some(endnotifier));
        let sender_ip_restaurant = cluster_sender::ClusterSender::new_mock(&name, restaurant_redirector.clone(), None);

        GatewayDePago::new(
            name.clone(),
            sender_registros_restaurantes,
            sender_ip_restaurant,
        )
        .start()
    }, gateways)
}




pub fn generate_n_gateway_actors(
                 count:usize,
                 builder: &mut ActorBuilder<GatewayDePago>,
                 builder_restaurantes: &mut ActorBuilder<Restaurante>, // Mejor q sea especifico a restaurantes? Y no mensajes comensal
                 builder_comensals: &mut ActorBuilder<Comensal>,
                 builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,

                 ) -> Result<Vec<NamedActor<GatewayDePago>>, bool> {
    let mut names= vec![];

    for i in 1..(count+1) {
        names.push(format!("Gateway-{}", i));
    }

    generate_gateway_actors(&names, builder, builder_restaurantes,
                         builder_comensals, builder_registros_restaurantes)
}