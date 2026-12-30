import org.apache.spark.sql.functions.{col, sum}

spark.sparkContext.setLogLevel("ERROR")
val pesos = spark.range(0, 10000000, 1, 4).select((col("id") % 100000 / 1000).as("kg")).cache()
pesos.count()

def consulta = pesos.select(sum(col("kg") * 2.20462))
val tiempos = (1 to 5).map { _ =>
  val inicio = System.nanoTime()
  consulta.collect()
  (System.nanoTime() - inicio) / 1e9
}
println(f"Scala ${tiempos.min}%.2f s  suma=${consulta.first().getDouble(0)}%,.0f")
pesos.select(col("kg") * 2.20462).explain()
System.exit(0)
