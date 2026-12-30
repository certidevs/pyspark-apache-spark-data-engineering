import contextlib
import io
import re

from consultas import difusion, lento, spark

pistas = ("Join", "Exchange", "EvalPython")
cortes = (", ENSURE", ", REPARTITION", ", false", ", [python", " HashedRelation")

for titulo, base in (("Tal como está", lento), ("Con los tres cambios", difusion)):
    salida = io.StringIO()
    with contextlib.redirect_stdout(salida):
        base.explain()
    print(titulo)
    for linea in salida.getvalue().splitlines():
        linea = re.sub(r"#\d+L?", "", linea).strip(" +-:")
        if "FileScan" in linea:
            print("   Lee:", ", ".join(re.findall(r"(\w+):(?:bigint|string)", linea)))
            print("   Filtra al leer:", re.search(r"PushedFilters: \[(.*?)\]", linea)[1])
        elif any(pista in linea for pista in pistas):
            for corte in cortes:
                linea = linea.split(corte)[0]
            print("  ", linea)
spark.stop()
