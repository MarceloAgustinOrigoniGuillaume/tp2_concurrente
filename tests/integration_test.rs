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

use pedidos_rust::actors::restaurante::Restaurante;
use pedidos_rust::repartidor::delivery::{DELAY_NOTIF, DeliveryActor, INIT_TIMEOUT};

use pedidos_rust::common::estado_del_pedido::EstadoDelPedido::*;

use pedidos_rust::actors::registro_restaurantes::RestaurantesCercanosA;
use pedidos_rust::actors::restaurante::NuevoPedido;
use pedidos_rust::actors::restaurante::PedidosDisponibles;

const TIME_RESTAURANT_PREP: u64 = 1000;
const DELIVERY_TIME: u64 = 5 * DELAY_NOTIF + INIT_TIMEOUT;
const CLEAN_DEAD_DELIVERY_TIME: u64 = DELAY_CLEAN_DELIVERIES * 5; // 4 for assume dead
const DELIVERY_COORD_INIT_TIME: u64 = TIMEOUT_REGISTER + TIMEOUT_ELECTION;

#[actix_rt::test]
async fn test_simple_standard_case() {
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

    tokio::time::sleep(std::time::Duration::from_millis(TIME_RESTAURANT_PREP)).await;

    //ActorBuilder::<Restaurante>::stop_actor(&mut restaurants[0], 100).await;

    ActorBuilder::<DeliveryActor>::start_actors_sequentially(&deliveries).await;

    tokio::time::sleep(std::time::Duration::from_millis(DELIVERY_TIME)).await;

    let validator = restaurant_builder.get_messages().await;

    let target_for_comensal = EventValidator::name_target(&comensals[0].name);

    let comensal_related_messages = validator.with_filter_by(|entry| {
        return entry.has_source_str(&comensals[0].name)
            || entry.has_target_str(&target_for_comensal);
    });

    comensal_related_messages.show();

    assert_eq!(
        comensal_related_messages.len(),
        12,
        "Messages related to comensal should be 12."
    );

    comensal_related_messages.assert(0, |entry| {
        entry.type_is::<RestaurantesCercanosA>();
    });

    comensal_related_messages.assert(1, |entry| {
        entry.type_is::<InformarRestaurantesCercanosA>();
    });

    comensal_related_messages.assert(2, |entry| {
        entry.type_is::<PedidosDisponibles>();
    });

    comensal_related_messages.assert(3, |entry| {
        entry.type_is::<InformarPedidosDisponibles>();
    });

    comensal_related_messages.assert(4, |entry| {
        entry.type_is::<NuevoPedido>();
    });

    comensal_related_messages.assert(5, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Tomado),
                "New State of order is not right! should be Tomado"
            );
        }
    });

    comensal_related_messages.assert(6, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Pagando),
                "New State of order is not right! should be Pagando"
            );
        }
    });

    comensal_related_messages.assert(7, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", PagoAceptado),
                "New State of order is not right! should be PagoAceptado"
            );
        }
    });

    comensal_related_messages.assert(8, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", EnPreparacion),
                "New State of order is not right! should be EnPreparacion"
            );
        }
    });

    comensal_related_messages.assert(9, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Listo),
                "New State of order is not right! should be Listo"
            );
        }
    });

    comensal_related_messages.assert(10, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", EnCamino),
                "New State of order is not right! should be EnCamino"
            );
        }
    });

    comensal_related_messages.assert(11, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Entregado),
                "New State of order is not right! should be Entregado"
            );
        }
    });
}

#[actix_rt::test]
async fn test_simple_delivery_crash_in_the_middle() {
    let tracker = MessageTracker::new().start();

    let mut delivery_coordinator_builder = get_simple_coordinator_builder(tracker.clone());
    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());

    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut restaurant_builder = get_simple_restaurant_builder(tracker.clone());
    let mut gateway_builder = get_simple_gateway_builder(tracker.clone());
    let mut registro_restaurants_builder =
        get_simple_registro_restaurantes_builder(tracker.clone());

    let mut backup_builder = get_simple_backup_builder(tracker.clone());

    let mut deliveries =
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

    tokio::time::sleep(std::time::Duration::from_millis(TIME_RESTAURANT_PREP)).await;

    //ActorBuilder::<Restaurante>::stop_actor(&mut restaurants[0], 100).await;

    ActorBuilder::<DeliveryActor>::start_actors_sequentially(&deliveries).await;

    tokio::time::sleep(std::time::Duration::from_millis(DELIVERY_TIME / 2)).await;

    ActorBuilder::<DeliveryActor>::stop_actor(&mut deliveries[0], 100).await;

    tokio::time::sleep(std::time::Duration::from_millis(CLEAN_DEAD_DELIVERY_TIME)).await;

    let validator = restaurant_builder.get_messages().await;

    let target_for_comensal = EventValidator::name_target(&comensals[0].name);

    let comensal_related_messages = validator.with_filter_by(|entry| {
        return entry.has_source_str(&comensals[0].name)
            || entry.has_target_str(&target_for_comensal);
    });

    //let restaurant_validator = filtered.with_filter_src(&restaurants[0].name);
    //filtered.show();

    comensal_related_messages.show();

    assert_eq!(
        comensal_related_messages.len(),
        12,
        "Messages related to comensal should be 12."
    );

    comensal_related_messages.assert(0, |entry| {
        entry.type_is::<RestaurantesCercanosA>();
    });

    comensal_related_messages.assert(1, |entry| {
        entry.type_is::<InformarRestaurantesCercanosA>();
    });

    comensal_related_messages.assert(2, |entry| {
        entry.type_is::<PedidosDisponibles>();
    });

    comensal_related_messages.assert(3, |entry| {
        entry.type_is::<InformarPedidosDisponibles>();
    });

    comensal_related_messages.assert(4, |entry| {
        entry.type_is::<NuevoPedido>();
    });

    comensal_related_messages.assert(5, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Tomado),
                "New State of order is not right! should be Tomado"
            );
        }
    });

    comensal_related_messages.assert(6, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Pagando),
                "New State of order is not right! should be Pagando"
            );
        }
    });

    comensal_related_messages.assert(7, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", PagoAceptado),
                "New State of order is not right! should be PagoAceptado"
            );
        }
    });

    comensal_related_messages.assert(8, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", EnPreparacion),
                "New State of order is not right! should be EnPreparacion"
            );
        }
    });

    comensal_related_messages.assert(9, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Listo),
                "New State of order is not right! should be Listo"
            );
        }
    });

    comensal_related_messages.assert(10, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", EnCamino),
                "New State of order is not right! should be EnCamino"
            );
        }
    });

    comensal_related_messages.assert(11, |entry| {
        entry.type_is::<Notificar>();
        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", Cancelado),
                "New State of order is not right! should be Cancelado"
            );
        }
    });
}
