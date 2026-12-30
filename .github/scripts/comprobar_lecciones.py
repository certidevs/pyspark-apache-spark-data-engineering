"""Sigue una lección de cada módulo como un alumno: preparar.py y sus programas, en brujula-spark."""

import os
import subprocess
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
PROYECTO = RAIZ / "brujula-spark"
LECCIONES = {
    "01-fundamentos/01-introduccion": ["comprobar.py", "ventas_canal.py"],
    "02-instalacion-entorno/02-sparksession": ["sesion.py", "reutilizar.py"],
    "03-dataframes/01-creacion-dataframes": ["con_esquema.py"],
    "04-sql/03-joins": ["conteo_joins.py", "broadcast_inner.py"],
    "05-transformaciones-avanzadas/08-limpieza-datos-sucios": ["limpieza_completa.py"],
    "06-rendimiento/04-optimizacion-rendimiento": ["aqe_por_defecto.py"],
    "07-tablas-abiertas/01-escritura-datos": ["escribir_ventas.py", "correccion.py dynamic"],
    "08-streaming/08-estado-transformwithstate": ["prueba_procesador.py", "martes.py", "avisos_con_almacen.py", "estado.py 4"],
    "09-ml/01-pipelines-ml": ["preparar.py"],
    "10-rdds/01-creacion-rdds": ["crear_rdds.py"],
    "11-produccion/01-testing": ["demostracion.py"],
}


def main() -> None:
    entorno = {**os.environ, "SPARK_LOCAL_IP": "127.0.0.1"}
    for leccion, programas in LECCIONES.items():
        print(f"\n== {leccion}", flush=True)
        subprocess.run([sys.executable, "preparar.py", leccion], cwd=RAIZ, check=True, stdout=subprocess.DEVNULL)
        for programa in programas:
            print(f"-- {programa}", flush=True)
            subprocess.run([sys.executable, *programa.split()], cwd=PROYECTO, env=entorno, timeout=600, check=True)
    print(f"\nLecciones comprobadas: {len(LECCIONES)}")


if __name__ == "__main__":
    main()
