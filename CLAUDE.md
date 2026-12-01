# saldo-tarjetas

Servicio en Go que recibe eventos del procesador de tarjetas (AUTHORIZATION / REVERSAL) y mantiene el saldo disponible por cuenta, en pesos colombianos enteros. El núcleo es la función pura `ApplyEvents`.

Este archivo es el índice para trabajar en el repositorio con un asistente. Lee solo la página que necesites para la tarea:

| Página | Cuándo leerla |
|---|---|
| [1. Reglas de negocio](docs/01-reglas-de-negocio.md) | Antes de tocar `internal/ledger` o cualquier cosa que decida si el saldo se mueve |
| [2. Diseño técnico](docs/02-diseno-tecnico.md) | Antes de tocar API, trabajador o almacenamiento |
| [3. Prácticas de código](docs/03-practicas-de-codigo.md) | Antes de escribir o revisar código Go |
| [4. Pruebas](docs/04-pruebas.md) | Antes de agregar o correr pruebas |
| [5. Modo shadow](docs/05-modo-shadow.md) | Diseño no implementado; solo como referencia |

## Instrucciones principales

1. **Las reglas viven en un solo lugar:** `ledger.Decide`. Ni la API ni el almacenamiento reimplementan reglas de negocio; solo construyen el estado y confirman la decisión.
2. **Dinero = `int64` en pesos enteros.** Nunca `float`, nunca redondeo, nunca pasar un monto por `float64` al leer JSON.
3. **Todo o nada.** El saldo cambia solo si el evento se procesa completo: saldo, transacción y estado del evento se confirman juntos o no se confirma nada.
4. **Nunca registrar datos sensibles.** En logs y mensajes de error van identificadores, paso, resultado y motivo; nunca montos, saldos, el cuerpo de la petición ni `DATABASE_URL`.
5. **Preguntar antes de:** cambiar una regla de negocio, agregar una dependencia (hoy solo `pgx/v5`), cambiar el contrato HTTP o tocar el esquema de la base.
6. **Una regla nueva entra con su prueba** y con su fila en la página de reglas.
7. **Verificar antes de dar algo por terminado:** correr la suite completa y reportar el resultado real, incluidas las pruebas omitidas.

## Comandos

```bash
go build ./... && go vet ./... && gofmt -l .
```

```bash
go test -race -count=1 -cover ./...
```

```bash
set -a && . ./dev.env && set +a && go run ./cmd/server
```

```bash
set -a && . ./dev.env && set +a && go test -tags e2e -race -count=1 -v ./e2e/
```

`dev.env` no está en el repositorio; el README explica cómo crearlo. Variables: `DATABASE_URL` (obligatoria), `PORT` (8080), `MAX_AMOUNT` (1.000.000.000), `LOG_LEVEL` (info), `TEST_DATABASE_URL` (activa las pruebas de integración y de punta a punta). Las credenciales van solo en variables de entorno.
