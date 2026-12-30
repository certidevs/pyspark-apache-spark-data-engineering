# Watermarks y ventanas temporales en Structured Streaming

Fija un watermark con withWatermark y decide cuánto retraso admite. Compara ventanas de una hora, deslizantes y de sesión, y lee qué descarta Spark y qué espera en la tabla.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/04-watermarks-ventanas
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`ventas_hora.py`](ventas_hora.py) | Ventas por hora con un watermark de una hora |
| [`deslizante.py`](deslizante.py) | Ventanas deslizantes |
| [`sesion.py`](sesion.py) | Ventanas de sesión |
| [`watermark_al_final.py`](watermark_al_final.py) | El fallo: el watermark después del groupBy |

Falla a propósito, porque la lección enseña ese error:

- `watermark_al_final.py`: `AnalysisException`, el *watermark* va antes de `groupBy`
