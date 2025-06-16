//use crate::testing::actor_messages::*;
//use crate::common::signal_messages::*;

use actix::prelude::{Actor, Addr, Handler};

use crate::wrappers::cluster_sender;
use crate::wrappers::distributed_cluster_sender::DistributedClusterSender;

use crate::common::distributed_manager::DistributedManager;

use crate::configs::DistributedNodeSpec;
use crate::deserial::resolver::*;

use crate::testing::actor_builder::*;
use crate::testing::message_tracker::MessageTracker;

use crate::actors::nodo_backup::*;
use crate::actors::restaurante::Restaurante;
use crate::actors::registro_restaurantes::RegistroRestaurantes;

use crate::common::distributed_messages::*;

///
/// DeliveryActor Builder creation
///
pub fn get_simple_backup_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<NodoBackup> {
    let mut resolver = ResolverBuilder::new();


    // Inicializacion de nodos
    resolver.add_message::<RegistrarNodoBackup>();
    resolver.add_message::<RecibirEstadoBackup>();

    // Eleccion de lider
    resolver.add_message::<ElectionMessage>();
    resolver.add_message::<AckMessage>();
    resolver.add_message::<NewLeaderMessage>();
    resolver.add_message::<LeaderHearbeat>();
    resolver.add_message::<RestartLeaderElectionBackup>();
    resolver.add_message::<NotifyAliveBackup>();
    resolver.add_message::<VerifyLeaderIsAliveBackup>();

    // Replicacion de mensajes para gossip
    resolver.add_message::<ReplicarPedido>();
    resolver.add_message::<ReplicarEliminacionDePedido>();
    resolver.add_message::<InicializarRestauranteBackup>();

    // Manejar estado de restaurantes
    resolver.add_message::<CleanDeadRestaurants>();

    // Mensajes especificos del actor
    resolver.add_message::<RestaurarOInicializarEstado>();
    resolver.add_message::<Guardar>();
    resolver.add_message::<Eliminar>();

    ActorBuilder::new(tracker, resolver)
}

///
/// DeliveryActor creation
///
pub fn recreate_backup(
    index: usize,
    actor: &mut NamedActor<NodoBackup>,
    builder: &mut ActorBuilder<NodoBackup>,
    builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
    builder_restaurantes: &mut ActorBuilder<Restaurante>,
) -> Result<(), bool> {
    let redirector_backups = builder.clone_redirector();
    let redirector_registros = builder_registros_restaurantes.clone_redirector();
    let redirector_restaurantes = builder_restaurantes.clone_redirector();

    
    let name = actor.name.clone();
    let index_clone = index;

    builder.recreate_actor(actor, |endnotifier| {
        let sender_registros = cluster_sender::ClusterSender::new_mock(
            &name,
            redirector_registros.clone(),
            None,
        );

        let sender_backups = DistributedClusterSender::new_mock(
                &name,
                redirector_backups.clone(),
                redirector_restaurantes.clone(),
                Some(endnotifier),
            );        

        NodoBackup::new(
            DistributedManager::new(
                &DistributedNodeSpec {
                    ip: name.clone(),
                    weight: index_clone,
                },
                index_clone,
                sender_backups,
            ),
            sender_registros,
        ).start()
    })
}

pub fn generate_backup_actors(
    backup_names: &Vec<String>,
    builder: &mut ActorBuilder<NodoBackup>,
    builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
    builder_restaurantes: &mut ActorBuilder<Restaurante>,
) -> Result<Vec<NamedActor<NodoBackup>>, bool> {
    let redirector_backups = builder.clone_redirector();
    let redirector_registros = builder_registros_restaurantes.clone_redirector();
    let redirector_restaurantes = builder_restaurantes.clone_redirector();

    builder.gen_actors_str(
        |index, name, endnotifier| {
            let sender_registros = cluster_sender::ClusterSender::new_mock(
                &name,
                redirector_registros.clone(),
                None,
            );

            let sender_backups = DistributedClusterSender::new_mock(
                    &name,
                    redirector_backups.clone(),
                    redirector_restaurantes.clone(),
                    Some(endnotifier),
                );        

            NodoBackup::new(
                DistributedManager::new(
                    &DistributedNodeSpec {
                        ip: name.clone(),
                        weight: index,
                    },
                    index,
                    sender_backups,
                ),
                sender_registros,
            ).start()
        },
        backup_names,
    )
}

pub fn generate_n_backup_actors(
    count: usize,
    builder: &mut ActorBuilder<NodoBackup>,
    builder_registros_restaurantes: &mut ActorBuilder<RegistroRestaurantes>,
    builder_restaurantes: &mut ActorBuilder<Restaurante>,
) -> Result<Vec<NamedActor<NodoBackup>>, bool> {
    let mut names = vec![];

    for i in 1..(count + 1) {
        names.push(format!("BackupNode-{}", i));
    }

    generate_backup_actors(&names, builder, builder_registros_restaurantes, builder_restaurantes)
}