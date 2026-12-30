from pyspark.sql.types import StringType, StructField, StructType
from pyspark.testing.utils import assertSchemaEqual


def motivo(error):
    lineas = [linea.strip() for linea in str(error).splitlines() if linea.strip()]
    return next((linea for linea in lineas if "DIFFERENT" in linea), lineas[0])


actual = StructType([StructField("ciudad", StringType(), True)])
esperado = StructType([StructField("ciudad", StringType(), False)])
assertSchemaEqual(actual, esperado)
print("Esquema por defecto: pasa aunque ciudad admita nulos")
try:
    assertSchemaEqual(actual, esperado, ignoreNullable=False)
except AssertionError as error:
    print("Esquema estricto: falla")
    print("Motivo:", motivo(error))
