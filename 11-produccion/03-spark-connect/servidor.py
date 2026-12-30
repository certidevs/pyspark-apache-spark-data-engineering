import os
import socket
import subprocess
import time
from pathlib import Path

import pyspark

puerto = os.environ.get("CONNECT_PUERTO", "15002")
raiz = Path.cwd()
run = raiz / ".run"
run.mkdir(exist_ok=True)
spark_home = Path(pyspark.__file__).resolve().parent
entorno = os.environ.copy()
entorno.update(
    SPARK_HOME=str(spark_home),
    SPARK_PID_DIR=str(run),
    SPARK_IDENT_STRING="brujula-connect",
    SPARK_LOCAL_IP="127.0.0.1",
)
with (run / "servidor.log").open("w") as log:
    subprocess.run(
        [
            str(spark_home / "sbin" / "start-connect-server.sh"),
            "--master",
            "local[2]",
            "--conf",
            f"spark.connect.grpc.binding.port={puerto}",
            "--conf",
            "spark.ui.enabled=false",
            "--conf",
            "spark.sql.session.timeZone=Europe/Madrid",
        ],
        cwd=raiz,
        env=entorno,
        stdout=log,
        stderr=subprocess.STDOUT,
        check=True,
    )

pid = None
for _ in range(60):
    ficheros = sorted(run.glob("spark-*.pid"))
    if ficheros:
        try:
            pid = int(ficheros[-1].read_text().strip())
            with socket.create_connection(("127.0.0.1", int(puerto)), 1):
                break
        except (ValueError, OSError):
            pass
    time.sleep(2)
if pid is None:
    raise RuntimeError(f"El servidor no responde en el puerto {puerto}")
(run / "servidor.pid").write_text(f"{pid}\n")
print(f"Servidor PID: {pid}, puerto: {puerto}")
