"""Comprueba las soluciones y los fallos claros de las prácticas."""

import os
import subprocess
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]


def ejecutar(ruta: Path, entorno: dict, timeout: int, captura: bool = False):
    return subprocess.run(
        [sys.executable, str(ruta.relative_to(RAIZ))],
        cwd=RAIZ,
        env=entorno,
        timeout=timeout,
        check=False,
        capture_output=captura,
        text=captura,
    )


def main() -> None:
    entorno = os.environ.copy()
    entorno["SPARK_LOCAL_IP"] = "127.0.0.1"
    practicas = sorted(RAIZ.glob("[0-9][0-9]-*/practicas/practica_*.py"))
    if not practicas:
        raise SystemExit("No encuentro prácticas")
    for practica in practicas:
        solucion = practica.parent / "soluciones" / f"{practica.stem}_resuelta.py"
        if not solucion.is_file():
            raise SystemExit(f"Falta la solución de {practica.relative_to(RAIZ)}")
        print(f"Solución: {solucion.relative_to(RAIZ)}", flush=True)
        resultado = ejecutar(solucion, entorno, 360)
        if resultado.returncode:
            raise SystemExit(f"La solución falló: {solucion.relative_to(RAIZ)}")
        print(f"Enunciado: {practica.relative_to(RAIZ)}", flush=True)
        resultado = ejecutar(practica, entorno, 120, captura=True)
        salida = (resultado.stdout or "") + (resultado.stderr or "")
        if resultado.returncode == 0 or "NotImplementedError" not in salida:
            raise SystemExit(
                f"El enunciado no falló con NotImplementedError: {practica.relative_to(RAIZ)}\n{salida}"
            )
    print(f"Prácticas comprobadas: {len(practicas)}")


if __name__ == "__main__":
    main()
