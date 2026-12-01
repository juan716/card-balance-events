# 5. Modo shadow (diseño, no implementado)

[← 4. Pruebas](04-pruebas.md) · [README](../README.md)

Cómo se llevaría el servicio a producción sin riesgo: encenderlo primero en **modo shadow** detrás de una bandera, procesar las notificaciones sin mover el saldo real, comparar contra el saldo del procesador y solo entonces activar el modo real.

No se implementó: un shadow sirve para contrastar un sistema nuevo con uno existente usando tráfico real, y aquí no hay ninguno de los dos. Con notificaciones emuladas equivale a las pruebas de punta a punta.

## Cómo funcionaría

| | Modo shadow (bandera encendida) | Modo real (bandera apagada) |
|---|---|---|
| Recepción y respuesta | Igual: valida y responde 204 | Igual |
| Decisión | La misma función del núcleo | La misma función del núcleo |
| Saldo real | **Nunca cambia** | Cambia si el evento se aplica |
| Saldo sombra | Cambia como si fuera real | No se toca |
| Registro del evento | Guardado y marcado como shadow | Guardado como real |
| Logs | Mismos pasos, con el campo modo = shadow | modo = real |

Reglas:
- **Un solo camino de código.** La bandera solo decide en qué estado se escribe (sombra o real); validación, reglas y motor de estados son idénticos. Así lo que se observa en shadow es lo que pasará en real.
- **El estado sombra existe** (saldos, transacciones y eventos propios) porque sin memoria un reverso nunca encontraría su autorización y la evaluación no serviría.
- **Idempotencia separada por modo.** Un `event_id` visto en shadow no bloquea ese mismo evento cuando llegue en real.
- **Seguro por defecto.** Si la bandera falta o tiene un valor inválido, el servicio arranca en shadow y lo dice en el log de arranque.
- El modo activo se ve en la consulta de salud y en cada línea de log.

## Cómo se evaluaría la corrida
Un reporte del modo shadow (consulta de la API y resumen en log) con:
- Total de eventos recibidos y cuántos quedaron Aplicados, Repetidos, Rechazados (por motivo) y Fallidos.
- Saldo sombra por cuenta frente al saldo real (que debe seguir igual al inicial).
- Eventos que quedaron sin terminar.
- Sin montos por evento ni datos sensibles: solo conteos, identificadores y saldos agregados por cuenta.

**Criterio para pasar a real:** todos los escenarios emulados coinciden con lo esperado, cero Fallidos, cero eventos sin terminar y saldo real intacto.

## Paso de shadow a real
Se apaga la bandera y se reinicia el servicio. El modo real empieza con los saldos iniciales y sin historia; lo ocurrido en shadow queda guardado solo como evidencia y nunca se promueve a real.

## Decisiones de diseño

| Tema | Elegido | Alternativa |
|---|---|---|
| Dónde vive la bandera | Configuración leída al arrancar | Valor en la base, cambiable en caliente |
| Qué guarda el modo shadow | Estado sombra completo, separado del real | Solo la decisión de cada evento, sin estado |
| Modo por defecto | Shadow: un olvido de configuración no mueve dinero | Real |
