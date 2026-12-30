"""Deja listos los dos proyectos de la lección: su configuración y sus datos de entrada.

    uv run python crear_pipelines.py

Hace por ti los `spark-pipelines init`, `mkdir`, `cp` y `rm` de la lección. El código de
las tablas ya está en brujula_pipeline/transformations y cdc_pipeline/transformations.
"""

import re
import shutil
import subprocess
import tempfile
from pathlib import Path

AQUI = Path(__file__).resolve().parent
ZONA = '\nconfiguration:\n  spark.sql.session.timeZone: "Europe/Madrid"\n'


def configurar(nombre: str) -> None:
    """Pide la configuración a spark-pipelines y le pone la carpeta de almacenamiento de este proyecto."""
    with tempfile.TemporaryDirectory(prefix="pipelines-") as temporal:
        subprocess.run(["spark-pipelines", "init", "--name", nombre], cwd=temporal, check=True, stdout=subprocess.DEVNULL)
        generado = (Path(temporal) / nombre / "spark-pipeline.yml").read_text(encoding="utf-8")
    almacen = (AQUI / nombre / "pipeline-storage").as_uri()
    texto = re.sub(r"^storage:.*$", f"storage: {almacen}", generado, flags=re.M)
    (AQUI / nombre / "spark-pipeline.yml").write_text(texto.strip() + "\n" + ZONA, encoding="utf-8")
    print(f"Listo: {nombre}/spark-pipeline.yml")


def main() -> None:
    configurar("brujula_pipeline")
    entrada = AQUI / "brujula_pipeline" / "entrada"
    entrada.mkdir(exist_ok=True)
    shutil.copy2(AQUI / "datos" / "exportacion_pedidos.csv", entrada)
    print("Listo: brujula_pipeline/entrada/exportacion_pedidos.csv")
    configurar("cdc_pipeline")
    (AQUI / "cdc_pipeline" / "eventos_pedidos").mkdir(exist_ok=True)
    print("Listo: cdc_pipeline/eventos_pedidos/")


if __name__ == "__main__":
    main()
