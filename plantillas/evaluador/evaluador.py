"""Evaluador de predicciones que guarda un informe JSON."""

import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def evaluar(
    df: DataFrame,
    ruta: str | Path,
    etiqueta: str = "real",
    prediccion: str = "prediction",
) -> dict:
    """Calcula RMSE y MAE y escribe un informe con el número de filas."""
    error = F.col(etiqueta).cast("double") - F.col(prediccion).cast("double")
    metricas = df.agg(
        F.count("*").alias("filas"),
        F.sqrt(F.mean(F.pow(error, 2))).alias("rmse"),
        F.mean(F.abs(error)).alias("mae"),
    ).first()
    informe = {
        "filas": metricas["filas"],
        "rmse": round(float(metricas["rmse"]), 4),
        "mae": round(float(metricas["mae"]), 4),
    }
    destino = Path(ruta)
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(json.dumps(informe, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return informe
