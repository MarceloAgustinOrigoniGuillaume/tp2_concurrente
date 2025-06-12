use std::env;
use actix::{Actor};


use pedidos_rust::configs::*;

use pedidos_rust::actors::nodo_backup::*;



use pedidos_rust::deserial::resolver::ResolverBuilder;

use pedidos_rust::common::distributed_messages::*;
use pedidos_rust::common::distributed_manager::DistributedManager;

use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::wrappers::distributed_cluster_sender::DistributedClusterSender;
use pedidos_rust::wrappers::cluster_sender::ClusterSender;



// cargo run --bin backup_node -- 127.0.0.1:50070
// cargo run --bin backup_node -- 127.0.0.1:50071
// cargo run --bin backup_node -- 127.0.0.1:50072

async fn start_listeners(address: String, backup_nodes: &Vec<DistributedNodeSpec>
                        , restaurants_register_nodes: &Vec<DistributedNodeSpec>) -> Result<(), String>{
    let (index, addresses) = parse_nodes_spec(&address, backup_nodes)?;

    let main_actor = NodoBackup::new(
        DistributedManager::new(
            &backup_nodes[index], index,
            DistributedClusterSender::new(addresses),
        ),
        
        ClusterSender::new(restaurants_register_nodes.clone())
    ).start();

    let mut resolver = ResolverBuilder::new();

    // Initialize
    // Cuando un nuevo nodo backup, este seria uno general de distributed. No se usa en backup
    //resolver.add_message::<RegisterDistributedNode>(); 

    resolver.add_message::<RegisterBackupNode>(); // Cuando un nuevo nodo backup
    
    resolver.add_message::<BackupJoinState>(); // Mensaje para recibir el estado base cuando se une el nodo.
    // Leader election
    resolver.add_message::<ElectionMessage>();
    resolver.add_message::<AckMessage>();
    resolver.add_message::<NewLeaderMessage>();
    resolver.add_message::<LeaderHearbeat>();

    // Forwarding, para el gossip!

    resolver.add_message::<ReplicarPedido>();
    resolver.add_message::<ReplicarEliminacionDePedido>();
    resolver.add_message::<InicializarRestauranteBackup>();

    //resolver.add_message::<NotifyRestauranteRemovido>(); // El lide notificaria cuando se muera! o alguna otra forma.
    // Check alive restaurants /notify 
    //resolver.add_message::<RestauranteAliveResponse>(); // Para lo del heartbeat por parte de restaurantes?

    // Backup specific specific
    resolver.add_message::<RestaurarOInicializarEstado>();
    resolver.add_message::<Guardar>();
    resolver.add_message::<Eliminar>();
    


    let listener = MessageListener::with_string(main_actor, &resolver, address);


    listener.listen_tcp().await;

    return Ok(())
}





#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() <2 {
        eprintln!("{} <IP:port>", args[0]);
        std::process::exit(1);
    }
    let address = args[1].clone();
    /*
    let weight:usize = match args[2].parse() {
        Ok(vl)=>vl,
        Err(err)=>{
            eprintln!("Invalid weight '{}' {}", args[2], err);
            std::process::exit(1);
        }
    };
    */

    match get_backup_nodes(DEF_CONFIG_FILE.to_string()) {

        Ok(nodes)=>{
            
            match start_listeners(address, &nodes, &Vec::new()).await {
                Ok(_) => {
                    println!("Gracefully finished backup node");
                }, 
                Err(err)=>{
                    eprintln!("Error at run backup node {}", err);
                    
                    let valid_ips = nodes.iter().map(|itm| itm.ip.clone()).collect::<Vec<_>>();
                    println!("Valid IPS {:?}", valid_ips);
                }
            }
        },

        Err(err)=>{
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }

    }


}