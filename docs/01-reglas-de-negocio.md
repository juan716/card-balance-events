# 1. Reglas de negocio

[← README](../README.md) · Siguiente: [2. Diseño técnico →](02-diseno-tecnico.md)

Qué le pasa al saldo disponible con cada evento del procesador. Todas las reglas están implementadas en un solo lugar, `ledger.Decide` (`internal/ledger`).

## Montos
- Entero de pesos colombianos, **mayor que cero**; unidad mínima 1 peso (sin centavos).
- Se rechaza: cero, negativo, decimal (incluso `50000.00`), exponente (`5e4`), texto, nulo, ausente.
- Tope por evento: 1.000.000.000, configurable (`MAX_AMOUNT`).

## Identidad
- `event_id` identifica el mensaje: es la llave de idempotencia.
- `tx_id` identifica la compra: único global, no por cuenta, y nunca se reutiliza.
- `ts` es informativo. Se procesa en **orden de llegada**; el saldo final depende de ese orden.
- Huella de contenido de un evento: tipo, cuenta, `tx_id` y monto (`ts` no cuenta).

## Qué pasa con cada evento
El saldo solo cambia cuando el resultado es **Aplicado**.

| Situación | Resultado | Motivo |
|---|---|---|
| Autorización válida | Aplicado: descuenta | — |
| Autorización mayor al saldo | Rechazado; el saldo **nunca** queda negativo | `INSUFFICIENT_FUNDS` |
| Autorización igual al saldo | Aplicado: saldo en cero | — |
| Autorización con `tx_id` ya usado (vigente o reversado) | Rechazado | `TX_ALREADY_EXISTS` |
| Reverso menor o igual a lo pendiente por reversar | Aplicado: devuelve el monto del reverso (parcial o total) | — |
| Reverso mayor a lo pendiente | Rechazado; no se recorta | `EXCEEDS_REVERSIBLE` |
| Reverso de transacción ya reversada por completo | Rechazado | `TX_ALREADY_REVERSED` |
| Reverso sin autorización (no existe o no ha llegado) | Rechazado; **no se memoriza**: si se reenvía después de la autorización, se aplica | `AUTHORIZATION_NOT_FOUND` |
| Reverso con otra cuenta | Rechazado | `ACCOUNT_MISMATCH` |
| Mismo `event_id`, mismo contenido | Duplicado: mismo resultado, saldo intacto | — |
| Mismo `event_id`, otro contenido | Rechazado | `EVENT_ID_CONFLICT` |
| Cuenta desconocida | Rechazado; nunca se crean cuentas | `UNKNOWN_ACCOUNT` |
| Tipo desconocido (también en minúsculas) | Rechazado | `UNKNOWN_EVENT_TYPE` |
| Campo obligatorio faltante | Rechazado, indicando el campo | `INVALID_EVENT` |
| Monto cero o negativo / sobre el tope | Rechazado | `INVALID_AMOUNT` / `AMOUNT_OUT_OF_RANGE` |

## Estados de la transacción
Autorizada → Reversada parcialmente → Reversada (final). La suma de reversos nunca supera lo autorizado.

## Invariantes (deben cumplirse siempre)
- El saldo nunca es negativo.
- Un `event_id` mueve el saldo como máximo una vez.
- Saldo final = saldo inicial − Σ (autorizado − reversado) de cada transacción.
- Un evento rechazado no afecta a los demás del lote.
- `ApplyEvents` no modifica los saldos iniciales que recibe.

## Caso del enunciado
A1 = 200.000 y A2 = 50.000; tras e1, e2 y e3 → **A1 = 100.000, A2 = 50.000**. Los mismos eventos en orden inverso → A1 = 50.000 (el reverso adelantado se rechaza).

## Decisiones y alternativas consideradas
El enunciado no define estos casos; se eligió una opción y se dejó escrita la alternativa.

| Tema | Elegido | Alternativa descartada | Costo de lo elegido |
|---|---|---|---|
| Autorización mayor al saldo | Rechazar | Aplicar y dejar el saldo negativo, marcando sobregiro | El saldo queda por encima de la realidad si el procesador ya aprobó la compra |
| Reverso sin su autorización | Rechazar; se aplica si se reenvía después | Guardarlo en espera hasta que llegue la autorización | El saldo final depende del orden de llegada |
| Orden de proceso | Orden de llegada | Reordenar por `ts` | Un reverso puede adelantarse a su autorización |
| Reverso con monto menor | Reverso parcial, hasta agotar lo autorizado | Solo reverso total | Más estados en la transacción |
| Reverso mayor a lo pendiente | Rechazar | Recortarlo a lo pendiente | El procesador debe corregir y reenviar |
| Tope por evento | 1.000.000.000, configurable | Sin tope | Una compra legítima mayor se rechazaría |
| Identidad de la transacción | `tx_id` global | `tx_id` por cuenta | Supone que el procesador no repite `tx_id` entre cuentas |
