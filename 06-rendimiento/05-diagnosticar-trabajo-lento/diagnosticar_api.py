import json
import os
import urllib.request
from datetime import datetime

BASE = os.environ.get("HISTORY_URL", "http://localhost:18080") + "/api/v1"


def pedir(ruta):
    with urllib.request.urlopen(BASE + ruta) as respuesta:
        return json.load(respuesta)


def segundos(etapa):
    formato = "%Y-%m-%dT%H:%M:%S.%f%Z"
    inicio = datetime.strptime(etapa["submissionTime"], formato)
    fin = datetime.strptime(etapa["completionTime"], formato)
    return (fin - inicio).total_seconds()


aplicaciones = pedir("/applications")
if not aplicaciones:
    raise SystemExit("No hay aplicaciones: revisa la carpeta de registros")

print("informe    total  etapa  tareas  mediana  máxima  disco")
for app in sorted(aplicaciones, key=lambda a: a["attempts"][0]["startTimeEpoch"]):
    ruta = f"/applications/{app['id']}/stages"
    larga = max(pedir(f"{ruta}?status=complete"), key=segundos)
    resumen = pedir(f"{ruta}/{larga['stageId']}/0/taskSummary?quantiles=0.5,1.0")
    mediana, maxima = resumen["executorRunTime"]
    total = app["attempts"][0]["duration"] / 1000
    disco = larga["diskBytesSpilled"] / 1024**2
    print(
        f"{app['name']:<10} {total:>4.0f} s  {segundos(larga):>3.0f} s"
        f"  {larga['numTasks']:>6}  {mediana:>4.0f} ms  {maxima:>4.0f} ms  {disco:>3.0f} MB"
    )
