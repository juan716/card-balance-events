# 2. Diseño técnico

[← 1. Reglas de negocio](01-reglas-de-negocio.md) · [README](../README.md) · Siguiente: [3. Prácticas de código →](03-practicas-de-codigo.md)

## Capas

| Paquete | Responsabilidad | Depende de |
|---|---|---|
| `internal/ledger` | Tipos, `Validate`, `Decide`, `State`, `ApplyEvents`. Puro | nada |
| `internal/store` | Interfaz `Store` y sus errores centinela | ledger |
| `internal/store/memory` | Implementación en memoria (pruebas), con inyección de fallos | store |
| `internal/store/postgres` | Implementación real con `pgx`; `schema.sql` embebido y aplicado al arrancar | store |
| `internal/api` | HTTP: decodificación estricta, validación, respuestas | ledger, store |
| `internal/worker` | Una sola gorutina que procesa los eventos recibidos en orden | store |
| `internal/obs` | Atributos y pasos de log | — |
| `internal/config` | Variables de entorno | ledger |
| `cmd/server` | Arranque, saldos iniciales (A1, A2) y apagado ordenado | todo |

## Flujo de un evento
1. `POST /events`: se decodifica de forma estricta y se valida con `ledger.Validate`.
2. `Store.Accept` lo guarda como Recibido **antes** de responder; aquí actúa la unicidad de `event_id`.
3. Se responde 204 y se despierta al trabajador.
4. El trabajador toma los Recibidos por orden de llegada y llama a `Store.Process`: bloquea, llama a `ledger.Decide` y confirma saldo + transacción + estado en una sola transacción.
5. Si `Process` falla por causa nuestra: 3 intentos con espera exponencial y luego queda Fallido. Reenviar el evento lo vuelve a evaluar.
6. Al arrancar, el trabajador retoma lo que quedó Recibido.

Estados del evento: Recibido → Aplicado | Rechazado | Fallido. Rechazado y Fallido vuelven a Recibido si el evento se reenvía.

## Contrato HTTP

| Ruta | Respuesta |
|---|---|
| `POST /events` | 204 aceptado (nuevo, repetido o reintento) · 400 `INVALID_FORMAT` (JSON o tipos mal formados; monto como texto, decimal o exponente) · 413 cuerpo mayor a 64 KiB · 422 con el motivo del núcleo (valor inválido) · 409 `EVENT_ID_CONFLICT` · 503 `UNAVAILABLE` con `Retry-After` |
| `GET /events/{event_id}` | 200 con estado, motivo y si es reintentable · 404 `EVENT_NOT_FOUND` |
| `GET /accounts/{account_id}/balance` | 200 con el saldo · 404 `ACCOUNT_NOT_FOUND` |
| `GET /healthz` | 200 · 503 si la base no responde |

- Un evento por petición. Toda respuesta lleva `X-Request-Id`.
- El 204 no dice si el evento se aplicó: el resultado se consulta por `event_id`.
- Reintentable: Fallido y Rechazado por `AUTHORIZATION_NOT_FOUND`.

## Base de datos
- Postgres. Tablas `accounts`, `transactions` y `events`; el esquema es idempotente y se aplica al arrancar bajo un candado de aviso.
- Los saldos iniciales se insertan solo si la cuenta no existe; nunca se sobrescriben.
- Orden de bloqueo fijo dentro de la transacción: evento → cuenta → transacción.

## Decisiones y alternativas consideradas

| Tema | Elegido | Alternativa descartada | Por qué |
|---|---|---|---|
| Respuesta al procesador | Asíncrona: 204 y proceso en segundo plano | Síncrona, con el resultado en la respuesta | Recepción rápida y resistente a picos; a cambio, el resultado se consulta |
| Qué se guarda antes del 204 | El evento, como Recibido | Solo en memoria | Un evento aceptado no se pierde si el proceso cae |
| Orden en segundo plano | Un solo trabajador | Una gorutina por evento, o un trabajador por cuenta | Garantiza el orden de llegada con la menor cantidad de piezas |
| Almacenamiento | Postgres | En memoria | Durable y válido con varias instancias |
| Condiciones de carrera | Bloqueo de fila por cuenta más unicidad en la base | Candado en la aplicación, o aislamiento serializable con reintento | Funciona con varias instancias y es fácil de razonar |
| Idempotencia | Unicidad de `event_id` al guardar el evento | Tabla aparte de llaves de idempotencia | La misma fila sirve de cola, de registro y de llave |
| Rechazos de negocio | No se memorizan: reenviar el evento lo vuelve a evaluar | Rechazo definitivo | Permite recuperar un reverso que llegó antes que su autorización |
| Conflicto de `event_id` | 409 en la recepción | Informarlo en la consulta de resultado | Ya se conoce al guardar el evento |
| Esquema | Se aplica al arrancar | Herramienta de migraciones | Sin dependencias extra; con datos reales se usarían migraciones |
| Dependencias | Librería estándar y `pgx` | Framework web, ORM | Menos superficie y nada oculto |
