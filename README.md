# Saldo de tarjetas a partir de eventos del procesador

Servicio en Go que recibe eventos del procesador de tarjetas (`AUTHORIZATION` y `REVERSAL`) y mantiene el saldo disponible por cuenta, en pesos colombianos enteros.

El núcleo es la función pura que pide el enunciado, `ApplyEvents(initialBalances, events)`, con sus pruebas. Alrededor hay un servicio HTTP con Postgres que usa exactamente esa misma lógica.

Con los datos del enunciado (A1 = 200.000, A2 = 50.000 y los tres eventos) el resultado es **A1 = 100.000 y A2 = 50.000**.

## Contenido
1. [Cómo correr](#cómo-correr)
2. [La función del enunciado](#la-función-del-enunciado)
3. [API](#api)
4. [Reglas de negocio](#reglas-de-negocio)
5. [Notas de diseño](#notas-de-diseño)
6. [Pruebas](#pruebas)
7. [Límites conocidos y qué haría en producción](#límites-conocidos-y-qué-haría-en-producción)
8. [Qué habría hecho mejor](#qué-habría-hecho-mejor)

## Cómo correr

Requisitos: Go 1.26 y Docker (solo para Postgres).

**Solo la función y sus pruebas** (no necesita base de datos):

```bash
go test -race -count=1 -cover ./...
```

**El servicio completo:**

1. Levantar Postgres. Elige una clave y úsala también en el paso 2.

```bash
docker run -d --name saldo_tarjetas_pg -p 127.0.0.1:5440:5432 -e POSTGRES_USER=saldo -e POSTGRES_PASSWORD=cambia-esta-clave -e POSTGRES_DB=saldo_tarjetas postgres:16-alpine
```

2. Crear el archivo `dev.env` en la raíz (está ignorado por git):

```
DATABASE_URL=postgres://saldo:cambia-esta-clave@127.0.0.1:5440/saldo_tarjetas?sslmode=disable
TEST_DATABASE_URL=postgres://saldo:cambia-esta-clave@127.0.0.1:5440/saldo_tarjetas?sslmode=disable
PORT=8090
```

3. Arrancar. El servicio crea las tablas y carga A1 y A2 si no existen.

```bash
set -a && . ./dev.env && set +a && go run ./cmd/server
```

4. Probar con el enunciado:

```bash
curl -i -X POST localhost:8090/events -d '{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":100000,"ts":"2026-11-30T10:00:00Z"}'
```

```bash
curl -i -X POST localhost:8090/events -d '{"event_id":"e2","type":"AUTHORIZATION","account_id":"A1","tx_id":"t2","amount":50000,"ts":"2026-11-30T10:01:00Z"}'
```

```bash
curl -i -X POST localhost:8090/events -d '{"event_id":"e3","type":"REVERSAL","account_id":"A1","tx_id":"t2","amount":50000,"ts":"2026-11-30T10:05:00Z"}'
```

```bash
curl localhost:8090/events/e3
```

```bash
curl localhost:8090/accounts/A1/balance
```

| Variable | Por defecto | Para qué |
|---|---|---|
| `DATABASE_URL` | obligatoria | Conexión a Postgres |
| `PORT` | 8080 | Puerto HTTP |
| `MAX_AMOUNT` | 1000000000 | Tope por evento, en pesos |
| `LOG_LEVEL` | info | `debug`, `info`, `warn`, `error` |
| `TEST_DATABASE_URL` | — | Activa las pruebas de integración y E2E |

## La función del enunciado

Está en [`internal/ledger`](internal/ledger/ledger.go):

```go
balances := ledger.ApplyEvents(
    map[string]int64{"A1": 200000, "A2": 50000},
    events,
)
// balances["A1"] == 100000, balances["A2"] == 50000
```

- No modifica el mapa de saldos iniciales; devuelve uno nuevo.
- Un evento inválido o rechazado no detiene a los demás.
- `ApplyEventsDetailed` devuelve además el resultado de cada evento (aplicado, duplicado o rechazado con motivo).
- Es pura: sin red, reloj, logs ni estado global. Mismo insumo, mismo resultado.

## API

| Ruta | Respuestas |
|---|---|
| `POST /events` | **204** aceptado · **400** formato inválido · **413** cuerpo mayor a 64 KiB · **422** valor inválido · **409** `event_id` reutilizado con otro contenido · **503** no pudimos guardarlo (reintentar) |
| `GET /events/{event_id}` | **200** con estado, motivo y si es reintentable · **404** |
| `GET /accounts/{account_id}/balance` | **200** con el saldo · **404** |
| `GET /healthz` | **200** · **503** si la base no responde |

La recepción es **asíncrona**: el 204 significa "lo guardé y lo voy a procesar", no "lo apliqué". El resultado se consulta por `event_id`:

| Estado | Significa |
|---|---|
| `RECEIVED` | Guardado, esperando al trabajador |
| `APPLIED` | Movió el saldo |
| `REJECTED` | No movió el saldo; `reason` dice por qué |
| `FAILED` | Fallo nuestro tras los reintentos; reenviar el evento lo vuelve a evaluar |

## Reglas de negocio

El enunciado deja mucho sin decir. Estas son las decisiones tomadas; el detalle y las alternativas descartadas están en [docs/01-reglas-de-negocio.md](docs/01-reglas-de-negocio.md).

| Situación | Qué pasa | Motivo |
|---|---|---|
| Autorización mayor al saldo | Se rechaza; el saldo nunca queda negativo | `INSUFFICIENT_FUNDS` |
| Reverso menor o igual a lo pendiente | Se aplica; puede ser parcial | — |
| Reverso mayor a lo pendiente | Se rechaza, no se recorta | `EXCEEDS_REVERSIBLE` |
| Reverso de algo ya reversado por completo | Se rechaza | `TX_ALREADY_REVERSED` |
| Reverso sin autorización, o que llega antes | Se rechaza; si se reenvía después, se aplica | `AUTHORIZATION_NOT_FOUND` |
| Reverso con otra cuenta | Se rechaza | `ACCOUNT_MISMATCH` |
| Mismo `event_id`, mismo contenido | Duplicado: no mueve el saldo | — |
| Mismo `event_id`, otro contenido | Se rechaza | `EVENT_ID_CONFLICT` |
| Otra autorización con un `tx_id` ya usado | Se rechaza | `TX_ALREADY_EXISTS` |
| Cuenta desconocida | Se rechaza; no se crean cuentas | `UNKNOWN_ACCOUNT` |
| Monto cero, negativo, decimal, texto o sobre el tope | Se rechaza | `INVALID_AMOUNT`, `AMOUNT_OUT_OF_RANGE`, `INVALID_FORMAT` |

Se procesa en **orden de llegada**; `ts` es informativo.

## Notas de diseño

Resumen de lo principal. Las decisiones con sus alternativas están en [docs/02-diseno-tecnico.md](docs/02-diseno-tecnico.md).

**Montos como enteros de 64 bits.** El enunciado dice "pesos, enteros" y el peso colombiano no usa centavos. Nunca se usa punto flotante: redondea y, por encima de 2^53, pierde pesos sin avisar. Al leer el JSON el monto se toma como literal entero, así que `50000.00`, `5e4` o `"50000"` se rechazan en vez de adivinarse. Antes de sumar se verifica el desbordamiento.

**Dos identificadores, dos trabajos.** `event_id` identifica el mensaje y es la llave de idempotencia: un reintento del procesador no mueve el saldo dos veces. `tx_id` identifica la compra y protege del caso en que el procesador reenvía lo mismo con otro `event_id`: una transacción se autoriza una sola vez y nunca devuelve más de lo que descontó.

**Motor de estados.** Una transacción pasa de Autorizada a Reversada parcialmente y a Reversada, que es final. Toda la lógica está en una sola función pura, `ledger.Decide`: recibe el evento y el estado actual y devuelve qué hacer, sin escribir nada. La API y el almacenamiento no reimplementan reglas; solo arman el estado y confirman la decisión.

**Todo o nada.** Cada evento se confirma en una única transacción de Postgres: saldo, transacción y estado del evento se escriben juntos o no se escribe nada. No existen estados a medias.

**Condiciones de carrera.** Las resuelve la base, no un candado en la aplicación, así que sirve con varias instancias:
- Bloqueo de la fila de la cuenta: dos eventos de la misma cuenta se atienden uno tras otro.
- Unicidad de `event_id` y de `tx_id`: de dos envíos simultáneos iguales, solo uno entra.
- Escrituras condicionales como red de seguridad: el saldo baja solo si alcanza.

**Respuesta asíncrona.** El evento se guarda como Recibido **antes** de responder 204, de modo que un evento aceptado nunca se pierde aunque el proceso caiga. Una sola gorutina lo procesa en orden de llegada, con su propio contexto (no el de la petición), tiempo límite por evento, tres intentos con espera exponencial y captura de pánicos. Al arrancar retoma lo que quedó pendiente. El costo es que el procesador debe consultar el resultado; a cambio, la recepción es rápida y resiste picos.

**Errores con dueño.** Se distingue lo que es culpa del cliente (400, 422, 409: no reintentar) de lo nuestro (503 y Fallido: reintentar, que es seguro por la idempotencia). Un rechazo de negocio nunca se reporta como fallo nuestro, ni al revés.

**Logs.** Estructurados en JSON, una línea por paso (`received`, `accepted`, `applied`, `rejected`, `duplicate`, `conflict`, `invalid`, `retry`, `failed`) con identificadores, resultado y motivo. Nunca montos, saldos, el cuerpo de la petición ni credenciales; hay pruebas que lo verifican.

**Decisiones discutibles, y por qué.**
- *Rechazar una compra que el procesador ya aprobó* deja nuestro saldo por encima de la realidad. Se prefirió no tener saldos negativos; el rechazo queda visible en la consulta y en el log para conciliar.
- *Rechazar el reverso que llega antes que su autorización* hace que el saldo final dependa del orden: los eventos del enunciado en orden inverso dan A1 = 50.000. La alternativa era guardarlo en espera; se prefirió menos estados y confiar en el reintento del procesador.
- *Un solo trabajador* garantiza el orden y limita el paralelismo, que aquí no importa.

## Pruebas

```bash
go test -race -count=1 -cover ./...
```

```bash
set -a && . ./dev.env && set +a && go test -tags e2e -race -count=1 -v ./e2e/
```

| Nivel | Qué cubre |
|---|---|
| Núcleo | Tabla de casos sobre `ApplyEvents`, `Decide` y el estado, más invariantes con secuencias seudoaleatorias de semilla fija. Cobertura 100 % |
| Paquetes | Almacenamiento en memoria, API, trabajador con fallos inyectados e integración API + trabajador. Cobertura sobre 95 % |
| Postgres | Integración contra una base real, en un esquema temporal |
| E2E | 15 escenarios contra el binario real con Postgres: enunciado, duplicados, reversos, montos inválidos, ráfaga de 100 eventos simultáneos, fallo a mitad, caída y recuperación, y logs |

Todo corre con el detector de carreras. Sin `TEST_DATABASE_URL`, las pruebas de Postgres y los E2E se omiten. Los 15 escenarios con su evidencia y la tabla de casos borde están en [docs/04-pruebas.md](docs/04-pruebas.md).

## Límites conocidos y qué haría en producción

- **Salida gradual.** Lo encendería primero en modo sombra detrás de una bandera: procesar el tráfico real sin mover saldos, comparar contra el saldo del procesador y solo entonces activar. Aquí no se implementó porque no hay sistema anterior ni tráfico real contra qué comparar. El diseño está en [docs/05-modo-shadow.md](docs/05-modo-shadow.md).
- **Aviso de vuelta al procesador** en vez de que consulte el resultado, con cortacircuitos y reintentos con espera en esa llamada.
- **Un trabajador por cuenta** (o una cola particionada por cuenta) para ganar paralelismo sin perder el orden.
- **Conciliación** periódica contra el procesador, que es lo que detecta las compras rechazadas por saldo y los reversos que nunca se reintentaron.
- **Autenticación del procesador** con firma HMAC del mensaje (o TLS mutuo) y límite de longitud en los identificadores que envía.
- **Migraciones versionadas** en vez de aplicar el esquema al arrancar.
- **Métricas y trazas**, además de los logs.

## Qué habría hecho mejor

Mirando la entrega con distancia, esto es lo que cambiaría o haría distinto.

**Alcance.** El enunciado pide una función y sus pruebas, y entregué además un servicio con Postgres y recepción asíncrona. Quise mostrar cómo se comporta la misma lógica con concurrencia y fallos reales, pero eso multiplica la superficie a revisar. Hoy entregaría primero la función sola, y el servicio como una segunda parte claramente separada.

**Planeación.** Antes de programar escribí una especificación de producto, una técnica y un plan de pruebas, pero las cerré demasiado rápido. Varias decisiones cambiaron con el trabajo ya en marcha: la respuesta pasó de síncrona a asíncrona, el almacenamiento de memoria a Postgres, y el reverso parcial entró después. Cada cambio obligó a volver a alinear reglas, contrato y pruebas. Con más tiempo habría dedicado una ronda más al plan: listar primero todas las preguntas que el enunciado deja abiertas, resolverlas con el negocio antes de diseñar, y dejar los criterios de aceptación fijos antes de escribir la primera línea. Habría salido un diseño más simple y con menos retrabajo.

**Dos reglas de negocio que no dejaría así.**
- *Rechazar el reverso que llega antes que su autorización.* Hace que el saldo final dependa del orden de llegada, y en una lista sin reintentos la compra queda descontada aunque fue anulada. Lo correcto es guardar ese reverso en espera y aplicarlo cuando llegue la autorización, para que el resultado sea el mismo en cualquier orden.
- *Rechazar una compra ya aprobada por falta de saldo.* El procesador ya le dijo que sí al comercio, así que el rechazo solo hace que nuestro saldo no refleje la realidad. Preferiría registrarla, marcar el sobregiro y alertar. En ambos casos lo ideal habría sido preguntar al negocio antes de decidir.

**Modelo de datos.** El saldo es una columna que se actualiza. Para dinero habría sido mejor un libro de movimientos que solo crece (un asiento por cada evento aplicado) y el saldo como resultado de sumarlo: deja rastro de auditoría y permite reconstruir o conciliar el saldo en cualquier momento.

**Procesamiento en segundo plano.**
- Con más de una instancia, cada una tendría su propio trabajador: nunca se aplicaría un evento dos veces, pero se perdería la garantía de orden. Faltó repartir el trabajo por cuenta o tomar los pendientes con bloqueo que salte filas ocupadas.
- Un evento que queda Fallido solo se recupera si el procesador lo reenvía. Faltó un reintento automático posterior y una alerta.
- El procesador tiene que consultar el resultado; faltó el aviso de vuelta.
- Un envío repetido responde 204 igual que uno nuevo; sería más claro distinguirlo en la respuesta.

**Operación.**
- No hay un solo comando que levante todo; faltó un archivo de composición con la base y el servicio.
- No hay integración continua que corra las pruebas en cada cambio.
- El esquema se aplica al arrancar; con datos reales usaría migraciones versionadas.
- Solo hay logs: faltaron métricas (eventos por resultado, tiempo de proceso, pendientes en cola) y trazas.

**Seguridad.**
- **Falta autenticar al procesador.** Hoy cualquiera que alcance el servicio puede enviar un evento y mover un saldo. Agregaría una firma HMAC: el procesador firma el cuerpo exacto de la petición más una marca de tiempo con un secreto compartido y la envía en una cabecera; el servicio recalcula la firma sobre los bytes recibidos, la compara en tiempo constante y rechaza con 401 lo que no coincida o llegue fuera de una ventana de pocos minutos, para evitar repeticiones. El secreto iría en un gestor de secretos, con rotación que acepte dos claves a la vez. Como alternativa o complemento, TLS mutuo entre el procesador y el servicio.
- Las rutas de consulta (resultado de un evento y saldo) tampoco piden credenciales; necesitarían autenticación propia.
- Los identificadores que envía el cliente se registran en el log sin límite de longitud ni de caracteres.

**Pruebas.** El arranque del servicio solo está cubierto por las pruebas de punta a punta, no por pruebas propias. Y las pruebas de invariantes usan semillas fijas; con pruebas basadas en propiedades o *fuzzing* habría explorado más combinaciones de orden y duplicados.

## Estructura

| Carpeta | Contenido |
|---|---|
| `internal/ledger` | Núcleo puro: tipos, `Decide`, `ApplyEvents` |
| `internal/store` | Interfaz de almacenamiento; `memory` y `postgres` |
| `internal/api` | HTTP: decodificación estricta, validación, respuestas |
| `internal/worker` | Procesamiento en segundo plano |
| `internal/obs`, `internal/config` | Logs y configuración |
| `cmd/server` | Arranque y apagado ordenado |
| `e2e` | Pruebas de punta a punta |
| `docs` | Reglas de negocio, diseño técnico, prácticas de código, pruebas y diseño del modo shadow |
| `CLAUDE.md` | Índice e instrucciones para trabajar en el repositorio con un asistente |
| `ENUNCIADO.md` | Enunciado original |
