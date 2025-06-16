//use crate::testing::actor_messages::*;
//use crate::common::signal_messages::*;

use actix::prelude::{Actor, Addr, Handler};

use crate::wrappers::cluster_sender;
use crate::wrappers::distributed_cluster_sender::DistributedClusterSender;

//use crate::configs::DistributedNodeSpec;
use crate::deserial::resolver::*;

use crate::testing::actor_builder::*;
use crate::testing::message_tracker::MessageTracker;

use crate::actors::comensal::*;
use crate::actors::registro_restaurantes::*;
use crate::actors::restaurante::Restaurante;


///
/// DeliveryActor Builder creation
///
pub fn get_simple_comensal_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<Comensal> {
    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<InformarRestaurantesCercanosA>();
    resolver.add_message::<InformarPedidosDisponibles>();
    resolver.add_message::<Notificar>();

    ActorBuilder::new(tracker, resolver)
}

///
/// DeliveryActor creation
///

pub fn recreate_comensal(
    index: usize,
    actor: &mut NamedActor<Comensal>,
    builder: &mut ActorBuilder<Comensal>,
    builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
    builder_restaurantes: &mut ActorBuilder<Restaurante>,
) -> Result<(), bool> {
    
    let redirector_registros = builder_registros_restaurantes.clone_redirector();
    let redirector_restaurantes = builder_restaurantes.clone_redirector();

    let name = actor.name.clone();
    let pos: i32 = index.try_into().unwrap();

    builder.recreate_actor(actor, |endnotifier| {
        let sender_registros = cluster_sender::ClusterSender::new_mock(
            &name,
            redirector_registros.clone(),
            Some(endnotifier),
        );

        let sender_restaurantes = cluster_sender::ClusterSender::new_mock(
            &name,
            redirector_restaurantes.clone(),
            None,
        );

        Comensal::new(
            name.clone(),
            (pos , pos),
            sender_registros,
            sender_restaurantes,
        )
        .start()
    })
}

pub fn generate_comensal_actors(
    comensal_names: &Vec<String>,
    builder: &mut ActorBuilder<Comensal>,
    builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
    builder_restaurantes: &mut ActorBuilder<Restaurante>,
) -> Result<Vec<NamedActor<Comensal>>, bool> {
    let redirector_registros = builder_registros_restaurantes.clone_redirector();
    let redirector_restaurantes = builder_restaurantes.clone_redirector();


    builder.gen_actors_str(
        |index, name, endnotifier| {
            let pos: i32 = index.try_into().unwrap();
            
            let sender_registros = cluster_sender::ClusterSender::new_mock(
                &name,
                redirector_registros.clone(),
                Some(endnotifier),
            );

            let sender_restaurantes = cluster_sender::ClusterSender::new_mock(
                &name,
                redirector_restaurantes.clone(),
                None,
            );

            Comensal::new(
                name.clone(),
                (pos , pos),
                sender_registros,
                sender_restaurantes,
            )
            .start()
        },
        comensal_names,
    )
}

pub fn generate_n_comensal_actors(
    count: usize,
    builder: &mut ActorBuilder<Comensal>,
    builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
    builder_restaurantes: &mut ActorBuilder<Restaurante>,
) -> Result<Vec<NamedActor<Comensal>>, bool> {
    let mut names = vec![];

    for i in 1..(count + 1) {
        names.push(format!("Comensal-{}", i));
    }

    generate_comensal_actors(&names, builder, builder_registros_restaurantes, builder_restaurantes)
}

///
/// Registro Restaurantes Builder Creation
///

pub fn get_simple_registro_restaurantes_builder(
    tracker: Addr<MessageTracker>,
) -> ActorBuilder<RegistroRestaurantes> {
    let mut resolver = ResolverBuilder::new();
    resolver.add_message::<RestaurarEstado>();
    resolver.add_message::<RestaurarOInicializarEstado>();
    resolver.add_message::<Registrar>();
    resolver.add_message::<Eliminar>();
    resolver.add_message::<RestaurantesCercanosA>();


    ActorBuilder::new(tracker, resolver)
}

///
/// RegistroRestaurante creation
///


pub fn recreate_registro_restaurantes(
    index: usize,
    actor: &mut NamedActor<RegistroRestaurantes>,
    builder: &mut ActorBuilder<RegistroRestaurantes>,
    builder_comensal: &mut ActorBuilder<Comensal>,
) -> Result<(), bool> {
    
    let redirector_registros = builder.clone_redirector();
    let redirector_comensals = builder_comensal.clone_redirector();

    let name = actor.name.clone();

    builder.recreate_actor(actor, |endnotifier| {
        let sender_registros = DistributedClusterSender::new_mock(
                &name,
                redirector_registros.clone(),
                redirector_comensals.clone(),
                Some(endnotifier),
            );

        let sender_ip = cluster_sender::ClusterSender::new_mock(
            &name,
            redirector_comensals.clone(),
            None,
        );
        RegistroRestaurantes::new(
                name.clone(),
                sender_registros,
                sender_ip,
            )
        .start()
    })
}




pub fn generate_coordinator_registro_restaurantes_actors(
    registros_names: &Vec<String>,
    builder: &mut ActorBuilder<RegistroRestaurantes>,
    builder_comensal: &mut ActorBuilder<Comensal>,
) -> Result<Vec<NamedActor<RegistroRestaurantes>>, bool> {
    let redirector_registros = builder.clone_redirector();
    let redirector_comensals = builder_comensal.clone_redirector();

    builder.gen_actors_str(
        |index, name, endnotifier| {
            let sender_registros = DistributedClusterSender::new_mock(
                    &name,
                    redirector_registros.clone(),
                    redirector_comensals.clone(),
                    Some(endnotifier),
                );

            let sender_ip = cluster_sender::ClusterSender::new_mock(
                &name,
                redirector_comensals.clone(),
                None,
            );
            RegistroRestaurantes::new(
                    name.clone(),
                    sender_registros,
                    sender_ip,
                ).start()
        },
        registros_names,
    )
}

pub fn generate_n_coordinator_registro_restaurantes_actors(
    count: usize,
    builder: &mut ActorBuilder<RegistroRestaurantes>,
    builder_comensal: &mut ActorBuilder<Comensal>,
) -> Result<Vec<NamedActor<RegistroRestaurantes>>, bool> {
    let mut coordinator_names = vec![];

    for i in 1..(count + 1) {
        coordinator_names.push(format!("RegistroRestaurantes-{}", i));
    }

    generate_coordinator_registro_restaurantes_actors(&coordinator_names, builder, builder_comensal)
}
