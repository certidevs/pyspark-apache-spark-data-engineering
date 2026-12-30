#!/usr/bin/env bash
# Instalación de PySpark con pip, conda y Docker: las órdenes de la lección, en orden.
# Esta lección crea un proyecto desde cero: cópialas de una en una en una carpeta tuya, fuera de este repositorio.

# === Prepara Java y el proyecto ===

# En macOS
brew install --cask temurin@21

# En Ubuntu y WSL 2
sudo apt install openjdk-21-jre-headless

java -version

uv init --bare --python 3.12
uv python pin 3.12
uv add "pyspark[sql]" "pandas<3"

# === Arranca una aplicación ===

# Copia antes en esa carpeta hola.py, quien.py y comprobar_pandas.py
uv run python hola.py

# === Corrige el Python de los workers ===

# La lección enseña este error a propósito
.venv/bin/python quien.py

# === Revisa JAVA_HOME ===

# La lección enseña este error a propósito
JAVA_HOME=/opt/java-que-no-existe uv run python hola.py

# === Mantén pandas en una versión compatible ===

uv add "pandas>=3"

# La lección enseña este error a propósito
uv run python comprobar_pandas.py

uv add "pandas<3"
uv run python -c "import pyspark.pandas"

# === Otras opciones de instalación y conexión ===

conda create -n brujula-spark python=3.12 -y
conda activate brujula-spark
conda install -c conda-forge pyspark "pandas<3" -y

docker run --rm -p 8888:8888 -v "$(pwd):/home/jovyan/work" quay.io/jupyter/pyspark-notebook:spark-4.3.0
