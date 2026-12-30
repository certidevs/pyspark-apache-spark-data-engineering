import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    sesion = (
        SparkSession.builder.master("local[2]")
        .appName("pruebas-brujula")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .getOrCreate()
    )
    sesion.sparkContext.setLogLevel("ERROR")
    yield sesion
    sesion.stop()
