use actix::prelude::*;

use pedidos_rust::testing::actor_builder::*;
use pedidos_rust::testing::actor_messages::EventValidator;

use pedidos_rust::testing::message_tracker::MessageTracker;

use pedidos_rust::testing::shortcuts::backup::*;
use pedidos_rust::testing::shortcuts::comensal::*;
use pedidos_rust::testing::shortcuts::repartidor::*;
use pedidos_rust::testing::shortcuts::restaurante::*;

use pedidos_rust::actors::comensal::*;
use pedidos_rust::actors::nodo_backup::NodoBackup;
use pedidos_rust::actors::registro_restaurantes::RegistroRestaurantes;
use pedidos_rust::repartidor::coordinator::{
    DELAY_CLEAN_DELIVERIES, DeliveryCoordinator, TIMEOUT_ELECTION, TIMEOUT_REGISTER,
};
use pedidos_rust::repartidor::delivery::{DELAY_NOTIF, DeliveryActor, INIT_TIMEOUT};

use pedidos_rust::actors::restaurante::Restaurante;

use pedidos_rust::actors::registro_restaurantes::RestaurantesCercanosA;
use pedidos_rust::actors::restaurante::NuevoPedido;
use pedidos_rust::actors::restaurante::PedidosDisponibles;

use pedidos_rust::testing::message_validator::MessageValidator;

const TIME_RESTAURANT_PREP: u64 = 1000;
const DELIVERY_TIME: u64 = 5 * DELAY_NOTIF + INIT_TIMEOUT;
const CLEAN_DEAD_DELIVERY_TIME: u64 = DELAY_CLEAN_DELIVERIES * 5; // 4 for assume dead
const DELIVERY_COORD_INIT_TIME: u64 = TIMEOUT_REGISTER + TIMEOUT_ELECTION;

pub async fn setup() -> MessageValidator {
    let tracker = MessageTracker::new().start();

    let mut delivery_coordinator_builder = get_simple_coordinator_builder(tracker.clone());
    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());

    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut restaurant_builder = get_simple_restaurant_builder(tracker.clone());
    let mut gateway_builder = get_simple_gateway_builder(tracker.clone());
    let mut registro_restaurants_builder =
        get_simple_registro_restaurantes_builder(tracker.clone());

    let mut backup_builder = get_simple_backup_builder(tracker.clone());

    let deliveries =
        generate_n_delivery_actors(1, &mut delivery_builder, &mut delivery_coordinator_builder)
            .unwrap();
    let coordinators = generate_n_coordinator_delivery_actors(
        1,
        &mut delivery_coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    let comensals = generate_n_comensal_actors(
        1,
        &mut comensal_builder,
        &mut registro_restaurants_builder,
        &mut restaurant_builder,
    )
    .unwrap();

    let restaurants = generate_n_restaurant_actors(
        1,
        &mut restaurant_builder,
        &mut gateway_builder,
        &mut delivery_coordinator_builder,
        &mut registro_restaurants_builder,
        &mut backup_builder,
        &mut comensal_builder,
    )
    .unwrap();

    let _gateways = generate_n_gateway_actors(
        1,
        &mut gateway_builder,
        &mut restaurant_builder,
        &mut comensal_builder,
        &mut registro_restaurants_builder,
    )
    .unwrap();

    let registros_rest = generate_n_registro_restaurantes_actors(
        1,
        &mut registro_restaurants_builder,
        &mut comensal_builder,
    )
    .unwrap();

    let backups = generate_n_backup_actors(
        1,
        &mut backup_builder,
        &mut registro_restaurants_builder,
        &mut restaurant_builder,
    )
    .unwrap();

    ActorBuilder::<RegistroRestaurantes>::start_actors_sequentially(&registros_rest).await;
    ActorBuilder::<NodoBackup>::start_actors_sequentially(&backups).await;
    ActorBuilder::<Restaurante>::start_actors_sequentially(&restaurants).await;
    ActorBuilder::<DeliveryCoordinator>::start_actors_sequentially(&coordinators).await;

    tokio::time::sleep(std::time::Duration::from_millis(DELIVERY_COORD_INIT_TIME)).await;
    ActorBuilder::<Comensal>::start_actors_sequentially(&comensals).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    ActorBuilder::<Comensal>::start_actors_sequentially(&deliveries).await;
    tokio::time::sleep(std::time::Duration::from_millis(DELIVERY_TIME)).await;

    let validator = restaurant_builder.get_messages().await;

    let target_for_comensal = EventValidator::name_target(&comensals[0].name);

    let comensal_related_messages = validator.with_filter_by(|entry| {
        entry.has_source_str(&comensals[0].name) || entry.has_target_str(&target_for_comensal)
    });

    comensal_related_messages
}

#[actix_rt::test]
async fn test_0_un_comensal_busca_restaurantes_cercanos_al_iniciar() {
    let events = setup().await;
    events.assert(0, |entry| {
        entry.type_is::<RestaurantesCercanosA>();
    });
}

#[actix_rt::test]
async fn test_1_un_comensal_recibe_los_restaurantes_cercanos() {
    let events = setup().await;
    events.assert(1, |entry| {
        entry.type_is::<InformarRestaurantesCercanosA>();
    });
}

#[actix_rt::test]
async fn test_2_un_comensal_pide_el_menu_de_un_restaurante() {
    let events = setup().await;
    events.assert(2, |entry| {
        entry.type_is::<PedidosDisponibles>();
    });
}

#[actix_rt::test]
async fn test_3_un_comensal_recibe_el_menu_de_un_restaurante() {
    let events = setup().await;
    events.assert(3, |entry| {
        entry.type_is::<InformarPedidosDisponibles>();
    });
}

#[actix_rt::test]
async fn test_4_un_comensal_hace_un_pedido() {
    let events = setup().await;
    events.assert(4, |entry| {
        entry.type_is::<NuevoPedido>();
    });
}

#[actix_rt::test]
async fn test_5_un_comensal_recibe_notificaciones() {
    let events = setup().await;
    events.assert(5, |entry| {
        entry.type_is::<Notificar>();
    });
}
