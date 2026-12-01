# Enunciado de la prueba técnica (texto original)

Nuestro procesador de tarjetas nos manda eventos. Implementa una función
applyEvents(initialBalances, events) que devuelva el saldo disponible por cuenta,
y tests que la cubran.

Saldos iniciales: A1 = 200000, A2 = 50000 (pesos, enteros).

Tipos de evento:
- AUTHORIZATION: una compra aprobada. Descuenta el monto del saldo disponible.
- REVERSAL: anula una autorización (mismo tx_id). Devuelve el monto.

Eventos:

    [
      {"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":100000,"ts":"2026-11-30T10:00:00Z"},
      {"event_id":"e2","type":"AUTHORIZATION","account_id":"A1","tx_id":"t2","amount":50000,"ts":"2026-11-30T10:01:00Z"},
      {"event_id":"e3","type":"REVERSAL","account_id":"A1","tx_id":"t2","amount":50000,"ts":"2026-11-30T10:05:00Z"}
    ]

## Alcance adicional a lo pedido

- Se entrega como aplicación backend en Go, desplegable.
- Montos: revisar a fondo el formato (pesos colombianos, enteros).
- Identificar de forma única la transacción y resolver idempotencia.
- Condiciones de carrera; decidir respuesta síncrona o asíncrona.
- Manejo de errores y respuestas: la respuesta depende de si el evento se aplicó o no; dejar claro cuándo se descuenta y cuándo no.
- El saldo solo cambia si la notificación se procesó completa (motor de estados).
- Logs de cada paso, sin datos sensibles.
- Plan de pruebas E2E y casos borde.
