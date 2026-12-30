from pyspark import pipelines as dp
from pyspark.sql import DataFrame


@dp.table
def cambios_pedidos() -> DataFrame:
    return spark.readStream.schema(
        "pedido_id INT, version INT, operacion STRING"
    ).json("eventos_pedidos")


dp.create_streaming_table("pedidos_estado")
dp.create_auto_cdc_flow(
    target="pedidos_estado",
    source="cambios_pedidos",
    keys=["pedido_id"],
    sequence_by="version",
    apply_as_deletes="operacion = 'DELETE'",
    except_column_list=["operacion"],
)
