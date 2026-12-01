# 4. Pruebas

[← 3. Prácticas de código](03-practicas-de-codigo.md) · [README](../README.md) · Siguiente: [5. Modo shadow →](05-modo-shadow.md)

## Cómo correr

```bash
go test -race -count=1 -cover ./...
```

```bash
TEST_DATABASE_URL=postgres://... go test -race -count=1 ./internal/store/postgres/
```

```bash
set -a && . ./dev.env && set +a && go test -tags e2e -race -count=1 -v ./e2e/
```

Las pruebas de Postgres se omiten sin `TEST_DATABASE_URL`. Cuando corren, crean un esquema temporal de nombre aleatorio y lo borran al terminar.

## Reglas
- Solo la librería estándar (`testing`, `httptest`).
- Siempre con `-race`. Las pruebas de concurrencia comparan el saldo final exacto contra lo aplicado.
- Pruebas por tabla con subpruebas; nombres en inglés y mensajes de fallo claros.
- Sin `time.Sleep` como sincronización: canales o sondeo con plazo. Reloj y esperas inyectables.
- Se prueba contra el contrato, no contra la implementación. Si una prueba falla, no se debilita: se corrige el código o se reporta.
- Toda regla de negocio nueva entra con su caso en la tabla de `internal/ledger/ledger_test.go` y, si aplica, en la prueba de invariantes.
- Las pruebas de logs verifican que no aparezcan montos ni saldos; mantenerlas al agregar pasos de log.
- Cobertura actual a conservar: núcleo 100 %; API, trabajador y memoria por encima de 95 %.

## Niveles
1. **Núcleo**: tabla de casos sobre `ApplyEvents`, `Decide` y `State`, más invariantes con secuencias seudoaleatorias de semilla fija.
2. **Paquetes**: almacenamiento en memoria, API con `httptest`, trabajador con fallos inyectados, e integración API + trabajador en proceso.
3. **E2E** (`e2e/`, etiqueta de compilación `e2e`): compila el binario real con detector de carreras, lo levanta contra Postgres con un esquema limpio por escenario y le hace llamadas HTTP reales.

## Escenarios de punta a punta
Contra el binario real con Postgres, un esquema limpio por escenario. Última corrida: 15 de 15 pasan, detector de carreras limpio.

| Escenario | Resultado | Evidencia |
|---|---|---|
| E1 Enunciado | Pasó | Tres 204, tres Aplicados, A1 = 100.000, A2 = 50.000 |
| E2 Duplicado y conflicto | Pasó | Reenvío 204 sin mover saldo; mismo `event_id` con otro monto responde 409 |
| E3 Doble reverso | Pasó | Segundo reverso Rechazado (ya reversada); A1 vuelve a 200.000 una sola vez |
| E3b Reverso parcial | Pasó | 30.000 Aplicado parcial, quedan 20.000; otro de 30.000 Rechazado (excede); 20.000 lo completa |
| E4 Reverso sin autorización | Pasó | Rechazado y reintentable; tras la autorización, el mismo reverso se aplica |
| E5 Monto inválido | Pasó | 11 variantes rechazadas en la recepción; ningún evento guardado; saldos intactos |
| E5b Saldo insuficiente | Pasó | 50.001 sobre A2 Rechazado; 50.000 Aplicado y A2 = 0 |
| E6 Cuenta desconocida, cuenta cruzada, `tx_id` reutilizado | Pasó | Los tres Rechazados con su motivo; A9 no se crea |
| E7 Petición mal formada | Pasó | 25 variantes con error de cliente; saldos intactos |
| E8 Ráfaga | Pasó | 100 simultáneas, todas Aplicadas, A1 = 100.000 exacto |
| E9 Mismo evento en paralelo | Pasó | 50 envíos, todos 204, un solo descuento; el log muestra 1 aceptado y 49 repetidos |
| E10 Autorización y reverso a la vez | Pasó | 20 rondas; solo las dos combinaciones válidas, saldo siempre coherente |
| E11 Fallo a mitad | Pasó | Tres intentos fallidos, queda Fallido, saldo intacto; al reenviar se aplica una vez |
| E11b Caída y recuperación | Pasó | Proceso terminado a la fuerza con el evento Recibido; al reiniciar se aplica una vez |
| E12 Logs | Pasó | Todas las líneas con paso e identificadores; sin montos, saldos ni credenciales |

E9 se verifica por el log y por conteo de filas, porque con respuesta asíncrona todas las recepciones responden 204. E11 provoca el fallo bloqueando la fila de la cuenta desde la prueba, sin tocar el código del servicio.

## Casos borde
Saldos de partida: A1 = 200.000 y A2 = 50.000. Todos están en la tabla de casos del núcleo; B23 solo existe en la capa HTTP.

| # | Caso | Entrada (resumen) | Saldo esperado | Respuesta esperada |
|---|---|---|---|---|
| B1 | Evento duplicado | Autorización de 100.000 en A1, enviada dos veces | A1 = 100.000 | 1.ª aplicado; 2.ª duplicado |
| B2 | Mismo `event_id`, contenido distinto | El mismo id, primero por 100.000 y luego por 70.000 | A1 = 100.000 | 1.ª aplicado; 2.ª rechazado: conflicto de `event_id` |
| B3 | Doble reverso | Autorización de 50.000 y dos reversos distintos de ella | A1 = 200.000 | 1.º aplicado; 2.º no aplicado: ya reversada |
| B4 | Reverso sin autorización | Reverso de una transacción inexistente | Sin cambio | No aplicado: sin autorización |
| B5 | Reverso antes que su autorización | Llega el reverso y luego la autorización de 50.000 | A1 = 150.000 | Reverso rechazado: sin autorización; autorización aplicada |
| B6 | Reenvío de un reverso rechazado | El reverso de B5 se reenvía ya llegada la autorización | A1 = 200.000 | Aplicado (el rechazo anterior no se memoriza) |
| B7 | Reverso con monto distinto | Autorización de 50.000, reverso de 30.000 | A1 = 180.000 | Aplicado, parcial: quedan 20.000 pendientes. Un segundo reverso de 20.000 lo completa (A1 = 200.000); uno de 30.000 se rechaza por exceder lo pendiente |
| B8 | Reverso con cuenta distinta | Autorización en A1, reverso de la misma transacción en A2 | A1 = 150.000; A2 = 50.000 | No aplicado: no coincide la cuenta |
| B9 | Autorización mayor al saldo | 60.000 sobre A2 | A2 = 50.000 | Rechazado: saldo insuficiente |
| B10 | Saldo exactamente en cero | 50.000 sobre A2 | A2 = 0 | Aplicado |
| B11 | Monto cero | Autorización por 0 | Sin cambio | Rechazado: monto inválido |
| B12 | Monto negativo | Autorización por −5.000 | Sin cambio | Rechazado: monto inválido |
| B13 | Monto decimal | 1.000,50 (también 1.000,0) | Sin cambio | Rechazado: monto inválido |
| B14 | Monto como texto | El número entre comillas | Sin cambio | Rechazado: monto inválido |
| B15 | Monto enorme | Número mayor al máximo de un entero de 64 bits | Sin cambio | Rechazado: monto inválido, sin desbordamiento |
| B16 | Cuenta desconocida | Evento sobre A9 | Sin cambio; A9 no aparece | No aplicado: cuenta desconocida |
| B17 | Tipo desconocido | Tipo distinto de los dos válidos (o en minúsculas) | Sin cambio | Rechazado: tipo inválido |
| B18 | Campos faltantes | Un caso por cada campo ausente o vacío | Sin cambio | Rechazado: indica el campo |
| B19 | Fecha inválida | `ts` vacío o que no es una fecha | Sin cambio | Rechazado: fecha inválida |
| B20 | Fuera de orden por `ts` | Los eventos del enunciado llegan con el `ts` más reciente primero | A1 = 50.000 | Reverso de t2 rechazado (sin autorización); las dos autorizaciones aplicadas |
| B21 | `tx_id` reutilizado | Segunda autorización, otro `event_id`, mismo `tx_id` (antes y después de reversar) | Sin cambio adicional | Rechazado: transacción ya existe |
| B22 | Lista vacía | Sin eventos | Igual a los iniciales | Sin resultados, sin error |
| B23 | Cuerpo mal formado | Texto que no es la estructura esperada, o cuerpo vacío | Sin cambio | Petición inválida |
| B24 | Saldos iniciales intactos | Cualquier lista válida | Los saldos de entrada siguen iguales tras la llamada; el resultado es una copia | — |
| B25 | Inválido en medio de una lista | Tres eventos, el segundo inválido | Solo cambian los dos válidos | 1.º y 3.º aplicados; 2.º rechazado |
