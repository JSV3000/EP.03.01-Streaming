# EP.03.01-Streaming

Actividad sobre Apache Spark Streaming de la materia Manejo Masivo de Datos.


## Ejercicio 1: Comparación de modos de salida (`Streaming2.py`)

Para las pruebas se enviaron de forma secuencial las frases:
1. `"Esta es la primera frase"`
2. `"Enviamos segunda linea primera"`

### 1. ¿Qué diferencia se observa entre el modo `update` y el modo `complete`?

* **Modo `complete`:** En cada micro-batch, Spark sobrescribe e imprime la **tabla completa de resultados acumulados** hasta ese momento. Al enviar la segunda frase, la consola vuelve a mostrar todas las palabras de la primera frase junto con las nuevas y el conteo actualizado de `"primera"` (`2`).
* **Modo `update`:** Funciona de forma similar a un *upsert*; en cada micro-batch Spark **solo imprime las filas que se agregaron o cuyo valor cambió** respecto al batch anterior. Al enviar la segunda frase, únicamente aparecen las palabras nuevas (`Enviamos`, `segunda`, `linea` con conteo `1`) y la palabra cuyo conteo se modificó (`primera` con conteo `2`), omitiendo las palabras de la primera frase que no sufrieron cambios (`Esta`, `es`, `la`, `frase`).

### 2. ¿Qué pasa al cambiar el `outputMode` a `append`?

Al iniciar la consulta en modo `append`, Spark detiene la ejecución y lanza una excepción:

> `AnalysisException: Append output mode not supported when there are streaming aggregations on streaming DataFrames/DataSets without watermark`

**Motivo:** El modo `append` está diseñado únicamente para insertar filas nuevas que nunca se volverán a modificar. Como en este ejercicio existe una agregación con estado (`groupBy("palabra").count()`), el conteo de cualquier palabra puede cambiar en el futuro si vuelve a llegar; sin un *watermark* definido, Spark no puede garantizar qué filas son definitivas para emitirlas una sola vez.

### Resumen de modos de salida

| Modo | Comportamiento | Compatibilidad con agregaciones sin *watermark* |
| :--- | :--- | :--- |
| **`complete`** | Sobrescribe y emite toda la tabla de resultados en cada micro-batch. | Soportado |
| **`update`** | Emite únicamente las filas nuevas o modificadas en el micro-batch actual. | Soportado |
| **`append`** | Emite solo filas nuevas asumiendo que no cambiarán en el futuro. | No soportado (lanza `AnalysisException`) |

---

## Ejercicio 2: Triggers (`processingTime="1 minute"`)

Al configurar el flujo con `.trigger(processingTime="1 minute")` en `Streaming2.py` y enviar varias frases con pocos segundos de diferencia entre sí:

* **Comportamiento observado:** Los resultados **no aparecen de inmediato** en la consola al presionar Enter en el servidor. En su lugar, Spark acumula todos los mensajes recibidos durante el intervalo y ejecuta el procesamiento de forma conjunta exactamente **cada 60 segundos**.
* **Conclusión:** A diferencia del comportamiento por defecto (donde cada micro-batch se dispara en cuanto llegan datos), el trigger por intervalo (`processingTime`) agrupa los eventos entrantes dentro de ventanas de tiempo fijas, lo que permite controlar la frecuencia de ejecución y procesar múltiples mensajes en un solo micro-batch.
