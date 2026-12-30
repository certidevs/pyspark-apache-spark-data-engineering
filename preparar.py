"""Deja una lección lista para seguirla tal como sale en el curso.

Uso, desde la carpeta del repositorio:

    uv run python preparar.py 03-dataframes/01-creacion-dataframes
    cd brujula-spark

Crea brujula-spark, la carpeta en la que se escriben las órdenes del curso, con
los datos de Brújula, y copia en ella los ficheros de la lección. Al preparar
otra lección se quitan los de la anterior. Lo que hayas cambiado tú no se
pierde: se guarda al lado, con el final .tuyo.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent
PROYECTO = RAIZ / "brujula-spark"
ANOTADO = PROYECTO / ".leccion.json"
NO_SE_COPIA = {"README.md", "ordenes.sh"}
CACHES = {"__pycache__", ".pytest_cache", ".venv", "spark-warehouse", "metastore_db"}

# Lo que comparten todas las lecciones, además de los datos: están en entorno/
COMUNES = ("comprobar.py", "almacen.py", "compose.yaml")

# Esta lección crea su propio proyecto desde cero
APARTE = {"02-instalacion-entorno/01-instalacion"}


def huella(fichero: Path) -> str:
    return hashlib.sha256(fichero.read_bytes()).hexdigest()


def lecciones() -> list[str]:
    return sorted(p.parent.relative_to(RAIZ).as_posix() for p in RAIZ.glob("[0-9]*/[0-9]*/README.md"))


def ficheros(leccion: Path) -> list[Path]:
    """Lo que la lección pone en el proyecto, con su ruta dentro de él."""
    todos = (p for p in sorted(leccion.rglob("*")) if p.is_file() and p.suffix != ".pyc")
    rutas = (p.relative_to(leccion) for p in todos)
    return [r for r in rutas if str(r) not in NO_SE_COPIA and not CACHES & set(r.parts)]


def crear_proyecto() -> None:
    """Prepara la carpeta de trabajo con los datos la primera vez."""
    datos = PROYECTO / "datos"
    if not (datos / "ratings.csv").is_file():
        subprocess.run([sys.executable, str(RAIZ / "datos" / "descargar.py")], check=True)
        shutil.copytree(RAIZ / "datos", datos, dirs_exist_ok=True, ignore=shutil.ignore_patterns("*.py", "*.md"))
    for nombre in COMUNES:
        shutil.copy2(RAIZ / "entorno" / nombre, PROYECTO / nombre)


def guardar_tuyo(fichero: Path) -> Path:
    """Aparta un fichero cambiado por el alumno sin pisar otro que ya apartara antes."""
    destino, n = fichero.with_name(f"{fichero.name}.tuyo"), 2
    while destino.exists():
        destino, n = fichero.with_name(f"{fichero.name}.tuyo-{n}"), n + 1
    return fichero.replace(destino)


def retirar_anterior() -> list[Path]:
    """Quita lo que puso la lección anterior y devuelve lo que has cambiado tú, ya apartado."""
    if not ANOTADO.exists():
        return []
    apartados = []
    for ruta, antes in json.loads(ANOTADO.read_text(encoding="utf-8")).items():
        fichero = PROYECTO / ruta
        if not fichero.is_file():
            continue
        if huella(fichero) == antes:
            fichero.unlink()
        else:
            apartados.append(guardar_tuyo(fichero))
        for carpeta in fichero.parents:
            if carpeta == PROYECTO or any(carpeta.iterdir()):
                break
            carpeta.rmdir()
    ANOTADO.unlink()
    return apartados


def preparar(leccion: str) -> tuple[list[Path], list[Path]]:
    """Copia la lección al proyecto. Devuelve lo copiado y lo tuyo que se ha apartado."""
    crear_proyecto()
    origen, apartados = RAIZ / leccion, retirar_anterior()
    copiados = ficheros(origen)
    for ruta in copiados:
        destino = PROYECTO / ruta
        if destino.is_file() and huella(destino) != huella(origen / ruta):
            apartados.append(guardar_tuyo(destino))
        destino.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(origen / ruta, destino)
    ANOTADO.write_text(json.dumps({r.as_posix(): huella(PROYECTO / r) for r in copiados}, indent=2), encoding="utf-8")
    return copiados, apartados


def main(argumentos: list[str]) -> int:
    hay = lecciones()
    pedida = Path(argumentos[0]).as_posix().strip("/") if len(argumentos) == 1 else ""
    if pedida not in hay:
        print(f"No existe la lección {pedida!r}." if pedida else "Di qué lección quieres preparar.")
        print("Uso: uv run python preparar.py <lección>\n\nLecciones:")
        print("\n".join(f"  {nombre}" for nombre in hay))
        return 1
    if pedida in APARTE:
        print(f"Esta lección crea un proyecto desde cero: sigue {pedida}/ordenes.sh en una carpeta tuya, fuera de este repositorio.")
        return 0
    copiados, apartados = preparar(pedida)
    print("Copiado a brujula-spark:")
    print("".join(f"  {ruta.as_posix()}\n" for ruta in copiados), end="")
    if apartados:
        print("Habías cambiado estos ficheros. Tu versión queda guardada en:")
        print("".join(f"  {fichero.relative_to(PROYECTO).as_posix()}\n" for fichero in apartados), end="")
    if (RAIZ / pedida / "ordenes.sh").exists():
        print(f"\nSigue las órdenes de {pedida}/ordenes.sh:\n  cd brujula-spark")
    else:
        print("\nEjecuta sus programas desde esa carpeta:\n  cd brujula-spark")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
