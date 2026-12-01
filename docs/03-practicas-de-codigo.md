# 3. Prácticas de código

[← 2. Diseño técnico](02-diseno-tecnico.md) · [README](../README.md) · Siguiente: [4. Pruebas →](04-pruebas.md)

## Go
- Go 1.26, módulo `saldo-tarjetas`. Librería estándar siempre que alcance; única dependencia externa: `github.com/jackc/pgx/v5`.
- Código y comentarios de código en inglés; documentación en español.
- `gofmt` limpio y `go vet` sin avisos antes de dar algo por terminado.
- Archivos pequeños, nombres claros, comentarios de documentación cortos que expliquen el porqué.
- Errores envueltos con `%w` y contexto (`postgres: process "e1": ...`); errores esperados como valores centinela (`store.ErrEventIDConflict`) y comparados con `errors.Is`.
- Constructores que reciben interfaces y dependencias inyectables (logger, reloj, espera entre reintentos) para poder probar sin esperas reales.

## Dinero
- `int64` en pesos enteros de punta a punta, incluida la columna `bigint` de la base.
- Al leer JSON el monto se toma como literal entero y se convierte con `strconv.ParseInt`; nunca pasa por `float64`.
- Antes de sumar se verifica el desbordamiento con aritmética sobre `math.MaxInt64`; nunca se confía en el desborde.

## Núcleo puro (`internal/ledger`)
- Sin red, reloj, logs ni estado global. Mismo insumo, mismo resultado.
- `Decide` no modifica lo que recibe y devuelve copias.
- El orden de las validaciones en `Decide` es parte del contrato: no reordenar sin actualizar la documentación y las pruebas.

## Concurrencia y atomicidad
- En Postgres, una transacción por evento con bloqueo de fila; orden de bloqueo fijo: evento → cuenta → transacción.
- Unicidad de `event_id` y `tx_id` en la base como red de seguridad, más actualizaciones condicionales (el saldo baja solo si alcanza).
- Ante cualquier error se deshace todo; no existen estados a medias.
- El trabajo en segundo plano usa su propio contexto, nunca el de la petición HTTP; los pánicos se capturan y no tumban el proceso.

## Logs
- `log/slog` estructurado en JSON, una línea por paso con el atributo `step`: `received`, `invalid`, `accepted`, `duplicate`, `conflict`, `applied`, `rejected`, `retry`, `failed`.
- Permitido: `request_id`, `event_id`, `tx_id`, `account_id`, `type`, `step`, `outcome`, `reason`, `field`, `attempt`, `duration_ms`, código HTTP, texto del error.
- Prohibido: montos, saldos, pendiente por reversar, cuerpo de la petición, `DATABASE_URL`. Los mensajes de error del almacenamiento tampoco los incluyen, porque se registran tal cual.
- Usar los ayudantes de `internal/obs` en vez de armar atributos a mano.

## Seguridad
- Credenciales solo por variable de entorno; nunca en el repo, en logs ni en mensajes de error.
- Límite de tamaño del cuerpo (64 KiB) y tiempos límite en el servidor HTTP.
- Pendiente: limitar longitud y caracteres de los identificadores que envía el cliente antes de registrarlos.
