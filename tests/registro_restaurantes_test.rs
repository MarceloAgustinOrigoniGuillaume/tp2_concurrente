use actix::prelude::*;

use pedidos_rust::testing::actor_builder::*;
use pedidos_rust::testing::actor_messages::EventValidator;

use pedidos_rust::testing::message_tracker::MessageTracker;

use pedidos_rust::testing::shortcuts::backup::*;
use pedidos_rust::testing::shortcuts::comensal::*;
use pedidos_rust::testing::shortcuts::repartidor::*;
use pedidos_rust::testing::shortcuts::restaurante::*;

use pedidos_rust::actors::comensal::*;
use pedidos_rust::actors::nodo_backup::{DELAY_BEFORE_CLEAN_RESTAURANTS, NodoBackup};
use pedidos_rust::actors::registro_restaurantes::RegistroRestaurantes;

use pedidos_rust::actors::comensal::InformarRestaurantesCercanosA;
use pedidos_rust::actors::registro_restaurantes::{
    Eliminar, Registrar, RestaurarEstado, RestaurarOInicializarEstado,
};
use pedidos_rust::actors::restaurante::Restaurante;

use pedidos_rust::testing::message_validator::MessageValidator;

pub async fn setup() -> (MessageValidator, MessageValidator) {
    let tracker = MessageTracker::new().start();

    let mut delivery_coordinator_builder = get_simple_coordinator_builder(tracker.clone());

    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut restaurant_builder = get_simple_restaurant_builder(tracker.clone());
    let mut gateway_builder = get_simple_gateway_builder(tracker.clone());
    let mut registro_restaurants_builder =
        get_simple_registro_restaurantes_builder(tracker.clone());

    let mut backup_builder = get_simple_backup_builder(tracker.clone());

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
        2,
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

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    ActorBuilder::<Comensal>::start_actors_sequentially(&comensals).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let validator = restaurant_builder.get_messages().await;

    let target_for_registros_rest_0 = EventValidator::name_target(&registros_rest[0].name);
    let target_for_registros_rest_1 = EventValidator::name_target(&registros_rest[1].name);

    let registro_restaurantes_related_messages_0 = validator.with_filter_by(|entry| {
        entry.has_source_str(&registros_rest[0].name)
            || entry.has_target_str(&target_for_registros_rest_0)
    });
    let registro_restaurantes_related_messages_1 = validator.with_filter_by(|entry| {
        entry.has_source_str(&registros_rest[1].name)
            || entry.has_target_str(&target_for_registros_rest_1)
    });

    (
        registro_restaurantes_related_messages_0,
        registro_restaurantes_related_messages_1,
    )
}

#[actix_rt::test]
async fn test_0_un_registro_de_restaurantes_intenta_obtener_el_estado_de_sus_copias() {
    let events = setup().await;
    events.0.assert(0, |entry| {
        entry.type_is::<RestaurarOInicializarEstado>();
    });
}

#[actix_rt::test]
async fn test_1_un_registro_de_restaurantes_recibe_el_estado_de_sus_copias() {
    let events = setup().await;
    events.0.assert(1, |entry| {
        entry.type_is::<RestaurarEstado>();
    });
}

#[actix_rt::test]
async fn test_2_un_registro_de_restaurantes_registra_un_restaurante() {
    let events = setup().await;
    events.0.assert(2, |entry| {
        entry.type_is::<Registrar>();
    });
}

#[actix_rt::test]
async fn test_3_algun_registro_de_restaurantes_recibe_el_pedido_de_los_restaurantes_cercanos() {
    let events = setup().await;

    let recibe_el_pedido_0 = if events.0.len() > 3 {
        events
            .0
            .assert(3, |entry| entry.type_is::<InformarRestaurantesCercanosA>());
        true
    } else {
        false
    };

    let recibe_el_pedido_1 = if events.1.len() > 3 {
        events
            .1
            .assert(3, |entry| entry.type_is::<InformarRestaurantesCercanosA>());
        true
    } else {
        false
    };

    assert!(
        recibe_el_pedido_0 || recibe_el_pedido_1,
        "Ninguno de los dos recibio InformarRestaurantesCercanosA"
    );
}

#[actix_rt::test]
async fn test_4_ambos_registro_de_restaurantes_eliminan_un_restaurante_caido() {
    let tracker = MessageTracker::new().start();

    let mut delivery_coordinator_builder = get_simple_coordinator_builder(tracker.clone());

    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut restaurant_builder = get_simple_restaurant_builder(tracker.clone());
    let mut gateway_builder = get_simple_gateway_builder(tracker.clone());
    let mut registro_restaurants_builder =
        get_simple_registro_restaurantes_builder(tracker.clone());

    let mut backup_builder = get_simple_backup_builder(tracker.clone());

    let _comensals = generate_n_comensal_actors(
        1,
        &mut comensal_builder,
        &mut registro_restaurants_builder,
        &mut restaurant_builder,
    )
    .unwrap();

    let mut restaurants = generate_n_restaurant_actors(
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
        2,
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

    tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
    ActorBuilder::<Restaurante>::stop_actor(&mut restaurants[0], 100).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        DELAY_BEFORE_CLEAN_RESTAURANTS * 5,
    ))
    .await;

    let validator = restaurant_builder.get_messages().await;

    let target_for_registros_rest_0 = EventValidator::name_target(&registros_rest[0].name);
    let target_for_registros_rest_1 = EventValidator::name_target(&registros_rest[1].name);

    let registro_restaurantes_related_messages_0 = validator.with_filter_by(|entry| {
        entry.has_source_str(&registros_rest[0].name)
            || entry.has_target_str(&target_for_registros_rest_0)
    });
    let registro_restaurantes_related_messages_1 = validator.with_filter_by(|entry| {
        entry.has_source_str(&registros_rest[1].name)
            || entry.has_target_str(&target_for_registros_rest_1)
    });
    registro_restaurantes_related_messages_0.show();
    registro_restaurantes_related_messages_1.show();

    registro_restaurantes_related_messages_0.assert(3, |entry| {
        entry.type_is::<Eliminar>();
    });
    registro_restaurantes_related_messages_1.assert(3, |entry| {
        entry.type_is::<Eliminar>();
    });
}
