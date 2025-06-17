[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/YmMajyCa)

## Índice

- [Como correr el Proyecto](#como-correr-el-proyecto)
- [Primera entrega: Diseño](#primera-entrega-diseño)
  - [Supuestos](#supuestos)
  - [Protocolos de Transporte](#protocolos-de-transporte)
  - [Herramientas de Concurrencia Distribuida](#herramientas-de-concurrencia-distribuida)
  - [Comensal](#comensal)
    - [Finalidad general](#finalidad-general)
    - [Estado Interno](#estado-interno)
    - [Mensajes que Envia](#mensajes-que-envia)
    - [Mensajes que Recibe](#mensajes-que-recibe)
    - [Casos de Interes](#casos-de-interes)
  - [Enum: EstadoDelPedido](#enum-estadodelpedido)
  - [Restaurante](#restaurante)
    - [Finalidad general](#finalidad-general-1)
    - [Estado Interno](#estado-interno-1)
    - [Mensajes que Envia](#mensajes-que-envia-1)
    - [Mensajes que Recibe](#mensajes-que-recibe-1)
    - [Casos de Interes](#casos-de-interes-1)
  - [Repartidor](#repartidor)
    - [Finalidad General](#finalidad-general-2)
    - [Estado Interno](#estado-interno-2)
    - [Mensajes que Envia](#mensajes-que-envia-2)
    - [Mensajes que Recibe](#mensajes-que-recibe-2)
    - [Casos de Interes](#casos-de-interes-2)
  - [GatewayDePago](#gatewaydepago)
    - [Finalidad general](#finalidad-general-3)
    - [Estado Interno](#estado-interno-3)
    - [Mensajes que Envia](#mensajes-que-envia-3)
    - [Mensajes que Recibe](#mensajes-que-recibe-3)
    - [Casos de Interes](#casos-de-interes-3)
  - [NodoCoordinador](#nodocoordinador)
    - [Finalidad general](#finalidad-general-4)
    - [Estado Interno](#estado-interno-4)
    - [Mensajes que Envia](#mensajes-que-envia-4)
    - [Mensajes que Recibe](#mensajes-que-recibe-4)
    - [Casos de Interes](#casos-de-interes-4)
  - [RegistroRestaurantes](#registrorestaurantes)
    - [Finalidad general](#finalidad-general-5)
    - [Estado Interno](#estado-interno-5)
    - [Mensajes que Envia](#mensajes-que-envia-5)
    - [Mensajes que Recibe](#mensajes-que-recibe-5)
    - [Casos de Interes](#casos-de-interes-5)
  - [NodoBackup](#nodobackup)
    - [Finalidad general](#finalidad-general-6)
    - [Estado Interno](#estado-interno-6)
    - [Mensajes que Envia](#mensajes-que-envia-6)
    - [Mensajes que Recibe](#mensajes-que-recibe-6)
    - [Casos de Interes](#casos-de-interes-6)
  - [Diagramas de procesos](#diagramas-de-procesos)
- [Diagramas Casos de Interes](#diagramas-casos-de-interes)
  - [Eleccion de lider](#eleccion-de-lider)
  - [Exclusion mutua](#exclusion-mutua)
  - [Preguntas](#preguntas)
- [Segunda entrega: Cambios](#segunda-entrega-cambios)
  - [Enum: EstadoDelPedido 2](#enum-estadodelpedido-2)
    - [Motivación de los cambios](#motivación-de-los-cambios)
  - [RegistroRestaurantes 2](#registrorestaurantes-2)
    - [Motivación de los cambios](#motivación-de-los-cambios-1)
    - [Mensajes que Envia](#mensajes-que-envia-7)
    - [Mensajes que Recibe](#mensajes-que-recibe-7)





---

# Como correr el Proyecto

Para correr un compilable
```
cargo run --bin <compilable> <parametros>
```

Para correr los tests
```
cargo test --features test-utils
```




---




# Primera entrega: Diseño

## Supuestos

- Un Comensal solo puede realizar un pedido a la vez
- Un Repartidor solo puedo tomar un pedido a la vez
- El Gateway de pago es resiliente

## Protocolos de Transporte

Se utlizara TCP como protocolo de transporte y JSON para definir la sintaxis de los campos

## Herramientas de Concurrencia Distribuida
1. Commits de dos fases para validar pagos en GatewayDePago
2. Exclusiones mutuas distribuidas para sincronizar el estado de los NodosCoordinadores duplicados




---




## Comensal

### Finalidad general

Modelara la app para los comensales.
Solicita pedidos y recibe notificaciones de estado.

### Estado Interno
```
ubicacion: (int, int)
nodos_coordinadores: Array<NodoCoordinador>
registros_restaurantes: Array<RegistroRestaurantes>

estado_del_pedido: Option<Enum<EstadoDelPedido>>
```

### Mensajes que Envia
```
RestaurantesCercanosA(Comensal, ubicacion: (int, int)) =se envia a=> RegistroRestaurantes
PedidosDisponibles() =se envia a=> Restaurante
NuevoPedido(Comensal, monto: int, ubicacion_comensal: (int, int)) =se envia a=> Restaurante
```

### Mensajes que Recibe
```
RegistroRestaurantes =envia=> InformarRestaurantesCercanosA(restaurantes_cercanos: Array<Restaurante>)
Restaurante =envia=> InformarPedidosDisponibles(menu: Array<monto: int>)
Restaurante =envia=> Notificar(nuevo_esta_del_pedido: EstadoDelPedido)
Repartidor =envia=> Notificar(nuevo_esta_del_pedido: EstadoDelPedido)
```

### Casos de Interes

Perdida del Comensal
    - Se vuelve al estado inicial

Rechazo del pago
    - Se cancela el pedido y se vuelve al estado inicial




---




## Enum: EstadoDelPedido
```
    EnPreparacion,
    Listo,
    EnCamino,
    Entregado,
    Cancelado,
    PagoRechazado,
```




---




## Restaurante

### Finalidad general

Modelara la app para los restaurantes.
Recibe pedidos, los prepara, y notifica estados.

### Estado Interno
```
ubicacion: (int, int)
nodos_coordinadores: Array<NodoCoordinador>
nodos_backup: Array<NodoBackup>
menu: Array<monto: int>

pedidos: Array<(Comensal, monto: int, ubicacion_comensal: (int, int))>
```

### Mensajes que Envia
```
RestaurarOInicializarEstado(Restaurante) =se envia a=> NodoBackup
Registrar(Restaurante, ubicacion: (int, int)) =se envia a=> RegistroRestaurantes
InformarPedidosDisponibles(menu: Array<monto: int>) =se envia a=> Comensal
SolicitarPago(Comensal, Restaurante, monto: int) =se envia a=> GatewayDePago
    Commit(Comensal, Restaurante, monto: int) =se envia a=> GatewayDePago (Si tengo stock)
    Deny(Comensal, Restaurante, monto: int) =se envia a=> GatewayDePago (Si no tengo stock)
Guardar(Comensal, monto: int, ubicacion_comensal: (int, int)) =se envia a=> NodoBackup
Notificar(nuevo_esta_del_pedido: EstadoDelPedido) =se envia a=> Comensal
DespacharPedidoListo(Comensal, monto: int, ubicacion_comensal: (int, int)) =se envia a=> NodoCoordinador
Eliminar(Comensal, monto: int) =se envia a=> NodoBackup
```

### Mensajes que Recibe
```
NodoBackup =envia=> RestaurarEstado(Array<(Comensal, monto: int, ubicacion_comensal: (int, int))>)
Comensal =envia=> PedidosDisponibles()
Comensal =envia=> NuevoPedido(monto: int, ubicacion_comensal: (int, int))
GatewayDePago =envia=> AceptarPago()
GatewayDePago =envia=> RechazarPago()
```

### Casos de Interes

Perdida del Restaurante
    - Si el Restaurante se recupera puede recuperar su estado del NodoBackup

Cancelación aleatoria por falta de stock
    - Se informa al Comensal y se descarta el pedido.




---




## Repartidor

### Finalidad General

Modelara la app para los repartidores.
Recibe pedidos listos y los entrega.

### Estado Interno
```
ubicacion: (int, int)
nodos_coordinadores: Array<NodoCoordinador>

pedidos_a_tomar: Array<(Comensal, ubicacion_comensal: (int, int))>
pedido_tomado: (Comensal, ubicacion_comensal: (int, int))
```

### Mensajes que Envia
```
Registrar() =se envia a=> NodoCoordinador
IntentarTomar(pedido: (Comensal, ubicacion_comensal: (int, int))) =se envia a=> NodoCoordinador
Notificar(nuevo_esta_del_pedido: EstadoDelPedido) =se envia a=> Comensal
NotificarEntrega(Comensal, ubicacion_comensal: (int, int)) =se envia a=> NodoCoordinador
```

### Mensajes que Recibe
```
NodoCoordinador =envia=> RestaurarEstado(pedido_tomado: (Comensal, ubicacion_comensal: (int, int)))
NodoCoordinador =envia=> InformarPedidosDisponibles(pedidos_disponibles: Array<(Comensal, ubicacion_comensal: (int, int))>)
NodoCoordinador =envia=> PedidoTomado(Comensal, ubicacion_comensal: (int, int))
NodoCoordinador =envia=> PedidoRechazado(Comensal, ubicacion_comensal: (int, int))
```

### Casos de Interes

Perdida del Repartidor
    - El NodoCordinador descarta el pedido y notifica al Comensal luego de un time-out




-----------




## GatewayDePago

### Finalidad general

Validar y asegurar pago del Comensal al Restaurante

### Estado Interno
```
cuentas: HashMap<Restaurante | Comensal, saldo: int>
solicitudes_de_pago: HashMap<Restaurante, Array<(Comensal, saldo: int, timestamp: int)>>
```

### Mensajes que Envia
```
AceptarPago(Comensal, monto: int) =se envia a=> Restaurante
RechazarPago(Comensal, monto: int) =se envia a=> Restaurante
Notificar(PagoRechazado) =se envia a=> Comensal
```

### Mensajes que Recibe
```
Restaurante =envia=> SolicitarPago(Comensal, Restaurante, monto: int)
                    (se simula con cierta probabilidad de rechazo aleatorio)
Restaurante =envia=> Commit(Comensal, Restaurante, monto: int)
Restaurante | GatewayDePago =envia=> Deny(Comensal, Restaurante, monto: int)
```

### Casos de Interes

Rechazo del Pago
    - La solicitud se resuelve como Deny y se informa al Restaurante y al Comensal

Perdida del Restaurante antes de un commit
    - Las solicitudes tienen un time-out, pasado este se descarta y se notifica al Comensal




---




## NodoCoordinador

### Finalidad general

Ofrecer pedidos listos a repartidores para que compitan por tomarlos.
Asegurar que los pedidos tomados sean entregados dentro de un tiempo establecido o notificar al cliente en caso contrario.

### Estado Interno
```
nodos_coordinadores: Array<NodoCoordinador>

repartidores: Array<Repartidor>
pedidos_listos: Array<(Comensal, ubicacion_comensal: (int, int), ubicacion_pedido: (int, int))>
pedidos_en_camino: Array<(Repartidor, Comensal, ubicacion_comensal: (int, int), timestamp)>
```

### Mensajes que Envia
```
RestaurarEstado(pedido_tomado: (Comensal, ubicacion_comensal: (int, int))) =se envia a=> Repartidor
InformarPedidosDisponibles(pedidos_disponibles: Array<(Comensal, ubicacion_comensal: (int, int))>) =se envia a=> Repartidor
PedidoTomado(Comensal, ubicacion_comensal: (int, int)) =se envia a=> Repartidor
PedidoRechazado(Comensal, ubicacion_comensal: (int, int)) =se envia a=> Repartidor
```

### Mensajes que Recibe
```
Repartidor =envia=> Registrar()
Restaurante =envia=> DespacharPedidoListo(Comensal, monto: int, ubicacion_comensal: (int, int))
Repartidor =envia=> IntentarTomar(pedido: (Comensal, ubicacion_comensal: (int, int)))
Repartidor =envia=> NotificarEntrega(Comensal, ubicacion_comensal: (int, int))
```

### Casos de Interes

Perdida de NodoCoordinador
    - Hay multiples nodos distribuidos y sincronizados

Perdida del repartidor
    - Se avisa al Comensal una vez terminado el time-out



---




## RegistroRestaurantes

### Finalidad general

Informa restaurantes disponibles por ubicacion.

### Estado Interno
```
nodos_registros: Array<RegistroRestaurantes>
restaurantes: HashMap<Restaurante, ubicacion>,
```

### Mensajes que Envia
```
InformarRestaurantesCercanos(restaurantes_cercanos: Array<Restaurante>) =se envia a=> Comensal
```

### Mensajes que Recibe
```
Restaurante =envia=> Registrar(Restaurante, ubicacion: (int, int))
NodoBackup =envia=> Eliminar(Restaurante)
Comensal =envia=> RestaurantesCercanosA(Comensal, ubicacion: (int, int))
```

### Casos de Interes

Perdida de Nodo
    - Hay multiples nodos distribuidos y sincronizados



---



## NodoBackup

### Finalidad general

Mantener una copia del estado de los pedidos de los Restaurantes.
Asegurar que los pedidos tomados sean preparados dentro de un tiempo establecido o notificar al cliente en caso contrario.

### Estado Interno
```
nodos_backup: Array<NodoBackup>
nodos_registro: Array<RegistroRestaurantes>
backup: HashMap<Restaurante, pedidos: Array<(Comensal, monto: int)>, timestamp: int>
```

### Mensajes que Envia
```
RestaurarEstado(Array<(Comensal, monto: int, ubicacion_comensal: (int, int))) =se envia a=> Restaurante
    (Si el Restaurante se recupera antes de que se termine el time-out el estado esta vacio)
Notificar(nuevo_esta_del_pedido: EstadoDelPedido) =se envia a=> Comensal
Eliminar(Restaurante) => RegistroRestaurantes
```

### Mensajes que Recibe
```
Restaurante =envia=> RestaurarOInicializarEstado()
Restaurante =envia=> Guardar(Comensal, monto: int, ubicacion_comensal: (int, int))
Restaurante =envia=> Eliminar(Comensal, monto: int)

```

### Casos de Interes

Perdida de Nodo
    - Hay multiples nodos distribuidos y sincronizados

Perdida de Restaurante registrado
    - Se informa al Comensal y al RegistroRestaurante.



---


## Diagramas de procesos

1. Restaurante **=envia=>** RestaurarOInicializarEstado(Restaurante) **=se envia a=>** NodoBackup
    > un nuevo Restaurante intenta recuperar su estado del Nodo Backup

2. NodoBackup **=envia=>** RestaurarEstado([]) **=se envia a=>** Restaurante
    > es la primera vez que se inicia el Restaurante, no tiene un estado previo

3. Restaurante **=envia=>** Registrar(Restaurante, ubicacion_restaurante) **=se envia a=>** RegistroRestaurantes
	> se agrega al Registro de Restaurantes para que lo de a conocer a los Comensales que busquen restaurantes cercanos

4. Comensal **=envia=>** RestaurantesCercanosA(Comensal, ubicacion_comensal) **=se envia a=>** RegistroRestaurantes
    > un nuevo Comensal solicita conocer los Restaurantes cercanos al Registro de Restaurantes

5. RegistroRetaurantes **=envia=>** InformarRestaurantesCercanosA(restaurantes_cercanos: Array<Restaurante>) **=se envia a=>** Comensal
    > el Registro de Restaurantes informa de los restaurantes cercanos al Comensal

6. Comensal **=envia=>** PedidosDisponibles() **=se envia a=>** Restaurante
    > el Comensal solicita conocer las opciones de pedidos disponibles para un Restaurante particular

7. Restaurante **=envia=>** InformarPedidosDisponibles(menu: Array<monto: int>) **=se envia a=>** Comensal
    > el Restaurante informa el menu disponible, para un mismo Restaurante, la oferta de pedidos se identifica por el precio

8. Comensal **=envia=>** NuevoPedido(Comensal, monto: int, ubicacion_comensal: (int, int)) **=se envia a=>** Restaurante
    > el Comensal intenta realizar su pedido

9. (Commits de dos fases inicio) Restaurante **=envia=>** SolicitarPago(Comensal, Restaurante, monto: int) **=se envia a=>** GatewayDePago
    > el Restaurante inicia la transaccion para realizar el pago

10. GatewayDePago **=envia=>** AceptarPago(Comensal, monto: int) **=se envia a=>** Restaurante
    > si el pago se puede realizar el gateway de pago reserva los recursos y el Restaurante revisa su stock para commitear la transaccion o rechazarla

11. Restaurante **=envia=>** Guardar(Comensal, monto: int, ubicacion_comensal: (int, int)) **=se envia a=>** NodoBackup
    > el Restaurante guarda una copia de su estado

12. Restaurante **=envia=>** Notificar(EnPreparacion) **=se envia a=>** Comensal
    > el Restaurante notifica al Comensal que su pedido esta en preparacion

13. Restaurante **=envia=>** (Commits de dos fases fin) Commit(Comensal, Restaurante, monto: int) **=se envia a=>** GatewayDePago
    > el Restaurante notifica al Gateway de pago para que finalice la transaccion

14. Repartidor **=envia=>** Registrar() **=se envia a=>** NodoCoordinador
    > un nuevo Repartidor se registra para recibir ofertas de pedidos a entregar

15. NodoCoordinador **=envia=>** InformarPedidosDisponibles(pedidos_disponibles: []) **=se envia a=>** Repartidor
    > el Nodo Coordinador envia los pedidos por los que se puede competir actualmente (si el Repartidor tuviera un pedido asignado en curso usa otro mensaje para restaurar su estado)

15. Restaurante **=envia=>** DespacharPedidoListo(Comensal, monto: int, ubicacion_comensal: (int, int)) **=se envia a=>** NodoCoordinador
    > el Restaurante termina de preparar el pedido y notifica al Nodo Coordinador para que se encargue de asignar un repartidor

16. Restaurante **=envia=>** Notificar(Listo) **=se envia a=>** Comensal
    > el Restaurante notifica al Comensal que su pedido esta listo

17. Restaurante **=envia=>** Eliminar(Comensal, monto: int) **=se envia a=>** NodoBackup
    > el Restaurante elimina el pedido de su backup una vez notificado el Nodo Coordinador y el Comensal

18. NodoCoordinador **=envia=>** InformarPedidosDisponibles(pedidos_disponibles: [PedidoListo]) **=se envia a=>** Repartidor
    > el Nodo Coordinador informa de que hay nuevas ofertas de pedidos disponibles que puede intentar tomar

19. Repartidor **=envia=>** IntentarTomar(pedido: (Comensal, ubicacion_comensal: (int, int))) **=se envia a=>** NodoCoordinador
    > el repartidor compite por tomar el pedido

20. NodoCoordinador **=envia=>** PedidoTomado(Comensal, ubicacion_comensal: (int, int)) **=se envia a=>** Repartidor
    > el Nodo Coordinador notifica al repartidor, ademas se guarda el registro de la asignacion junto con un time-out, el repartidor puede recuperarse dentro del tiempo o el Comensal es notificado en caso de que time-out llegue a su fin

21. Repartidor **=envia=>** Notificar(EnCamino) **=se envia a=>** Comensal
    > el repartidor notifica al Comensal que el pedido esta en camino

(Simular viaje)

22. Repartidor **=envia=>** Notificar(Entregado) **=se envia a=>** Comensal
    > el repartidor notifica al Comensal que el pedido fue entregado

23. Repartidor **=envia=>** NotificarEntrega(Comensal, ubicacion_comensal: (int, int)) **=se envia a=>** NodoCoordinador
    > el repartidor notifica al Nodo Coordinador que el pedido fue entregado

# Diagramas Casos de Interes

Para detallar a la identidad RegistroRestaurantes modelamos lo siguiente:

![alt text](./doc_imgs/funcionamientoDeEntidadRegistroRestaurante.png)

Puede suceder que Restaurante se caiga y luego restaure su estado anterior:

![alt text](./doc_imgs/elRestauranteSeCaeDuranteUnPedidoYVuelve.png)

O que Restaurante se caiga y no vuelva:

![alt text](./doc_imgs/unRestauranteSeCaeDuranteUnPedidoYNoVuelve.png)

En este ultimo caso, internamente se realizara el siguiente "consenso" entre las instancias NodoBackup existentes:

![alt text](./doc_imgs/consensoEntreNodosFrenteALaCaidaDeUnRestaurante.png)

## Eleccion de lider
El siguiente diagrama aplica para estos casos:

- Se cae el NodoBackup
- Eleccion de NodoCoordinador
    - Por ejemplo, de los repartidores luego de que se cae el coordinador

![alt text](./doc_imgs/eleccionDeLiderEntreNodosFrenteALaCaidaDelLider.png)

## Exclusion mutua

El siguiente diagrama lo utilizamos para modelar el caso de que un pedido intenta ser tomado por mas de un Repartidor:

![alt text](./doc_imgs/dosRepartidoresIntentanTomarUnMismoPedido.png)

## Preguntas

`
Este nodo backup y registro de restaurantes son una unica instancia de un proyecto? Por que no puede hacerlo el restaurante?
`

No, son nodos distintos con responsabilidades diferentes.

- NodoBackup : Mantiene una copia del listado de pedidos activos de los restaurantes
- RegistroRestaurantes : Mantiene listado de restaurantes activos e indica por cercanía a los comensales.

Existen para mantener los broadcasts controlados. Se asume que se tendrá una cantidad fija de nodos backup , no de restaurantes.

`
¿Que pasa cuando se cae cada una de las aplicaciones del sistema?
`

- Comensal: Se vuelve al estado inicial
- Restaurante: Si el Restaurante se recupera puede recuperar su estado del NodoBackup
- Repartidor: Puede recuperar estado, pero el NodoCordinador descarta el pedido y notifica al Comensal luego de un time-out
- GatewayDePago: Asumimos que el Gateway de pago es resiliente
- NodoCoordinador: Hay multiples nodos distribuidos, pide estado por broadcast
- RegistroRestaurantes: Hay multiples nodos distribuidos, pide estado por broadcast
- NodoBackup: Hay multiples nodos distribuidos, pide estado por broadcast

`
¿Que pasa si se cae un restaurante que esta preparando un pedido? Que pasa con el pedido, el repartidor y comensal?
`

- Comensal: no recupera estado anterior, pero, le van a seguir llegando notificaciones del pedido
- Restaurante: Puede obtener su estado y retomar su ejecución si vuelve antes del timeout del NodoBackup
- Repartidor: Puede obtener su estado y retomar su ejecución si vuelve antes del timeout del NodoCoordinador




---




# Segunda entrega: Cambios

## Enum: EstadoDelPedido 2

### Motivación de los cambios

Se agregaron notificaciones y estados extras para el estado del pedido

```
    Tomado,
    Pagando,
    PagoAceptado
```



---




## RegistroRestaurantes 2

### Motivación de los cambios

Se agregaron mensajes para la sincronización y recuperación de caídas

### Mensajes que Envia
```
RestaurarOInicializarEstado(nodo_registro: RegistroRestaurantes) =se envia a=> RegistroRestaurantes
RestaurarEstado(restaurantes: Array<(RegistroRestaurantes, ubicacion)) =se envia a=> RegistroRestaurantes
```

### Mensajes que Recibe
```
RegistroRestaurantes =envia=> RestaurarOInicializarEstado(nodo_registro: RegistroRestaurantes)
RegistroRestaurantes =envia=> RestaurarEstado(restaurantes: Array<(RegistroRestaurantes, ubicacion))
```