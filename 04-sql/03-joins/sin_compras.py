from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("sin-compras")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

pedidos = spark.read.csv(
    "datos/pedidos.csv", header=True,
    schema="pedido_id int, cliente_id int, fecha timestamp, "
    "canal string, estado string",
)
clientes = spark.read.csv(
    "datos/clientes.csv", header=True,
    schema="cliente_id int, nombre string, ciudad string, "
    "fecha_alta date, captacion string",
)

compras = pedidos.filter("estado <> 'Cancelado'")
compras.createOrReplaceTempView("compras")
clientes.createOrReplaceTempView("clientes")


def contar(consulta):
    return spark.sql(consulta).first()["n"]


print("Sin ningún pedido:", clientes.join(pedidos, "cliente_id", "left_anti").count())
print("Con alguna compra (left_semi):",
      clientes.join(compras, "cliente_id", "left_semi").count())
print("left_anti:", clientes.join(compras, "cliente_id", "left_anti").count())
print("NOT EXISTS:", contar(
    "SELECT count(*) AS n FROM clientes c WHERE NOT EXISTS "
    "(SELECT 1 FROM compras p WHERE p.cliente_id = c.cliente_id)"
))
print("NOT IN:", contar(
    "SELECT count(*) AS n FROM clientes "
    "WHERE cliente_id NOT IN (SELECT cliente_id FROM compras)"
))

spark.sql(
    "CREATE OR REPLACE TEMP VIEW compras_nulo AS "
    "SELECT cliente_id FROM compras UNION ALL SELECT CAST(NULL AS INT)"
)
print("Con un nulo, NOT IN:", contar(
    "SELECT count(*) AS n FROM clientes "
    "WHERE cliente_id NOT IN (SELECT cliente_id FROM compras_nulo)"
))
print("Con un nulo, NOT EXISTS:", contar(
    "SELECT count(*) AS n FROM clientes c WHERE NOT EXISTS "
    "(SELECT 1 FROM compras_nulo p WHERE p.cliente_id = c.cliente_id)"
))

spark.sql(
    """
    SELECT c.cliente_id, c.nombre,
           count(p.pedido_id) AS compras,
           COALESCE(CAST(max(p.fecha) AS STRING), 'nunca') AS ultima
    FROM clientes c
    LEFT JOIN compras p ON c.cliente_id = p.cliente_id
    GROUP BY c.cliente_id, c.nombre
    ORDER BY compras, c.cliente_id
    LIMIT 3
    """
).show(truncate=False)
spark.stop()
