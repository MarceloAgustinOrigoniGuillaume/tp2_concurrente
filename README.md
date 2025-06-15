[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/YmMajyCa)


# Como correr los tests
Para correr un compilable
```
cargo run --bin <compilable> <parametros> 
```

Para correr los tests
```
cargo test --features test-utils 
```



# Primera entrega: Diseño

## Supuestos

- Un Comensal solo puede realizar un pedido a la vez
- Un Repartidor solo puedo tomar un pedido a la vez
- El Gateway de pago es resiliente

## Protolos de Transporte

Se utlizara TPC como protocolo de transporte y JSON para definir la sintaxis de los campos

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
