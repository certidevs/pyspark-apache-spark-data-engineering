import os
import signal
import subprocess
import time
from pathlib import Path

pid = int((Path.cwd() / ".run" / "servidor.pid").read_text().strip())
comando = subprocess.check_output(
    ["ps", "-p", str(pid), "-o", "command="], text=True
)
if "SparkConnectServer" not in comando:
    raise RuntimeError(f"El PID {pid} no es el servidor de Spark Connect")
os.kill(pid, signal.SIGTERM)
for _ in range(30):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        break
    time.sleep(1)
else:
    raise RuntimeError(f"El servidor {pid} no ha terminado")
print(f"Servidor {pid} parado por su PID")
