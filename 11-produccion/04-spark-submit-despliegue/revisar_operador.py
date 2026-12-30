import json
from pathlib import Path

manifiesto = json.loads(Path("operador.json").read_text())
spec = manifiesto["spec"]
print(f"apiVersion: {manifiesto['apiVersion']}")
print(f"kind: {manifiesto['kind']}")
print(f"nombre: {manifiesto['metadata']['name']}")
print(f"Spark: {spec['runtimeVersions']['sparkVersion']}")
print(f"entrada: {spec['pyFiles']}")
