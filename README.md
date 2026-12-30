# PySpark y Apache Spark: código, datos y prácticas

Material de trabajo del curso [PySpark y Apache Spark](https://campus.certidevs.com/catalogo/cursos/certificado-completo-pyspark-apache-spark) de CertiDevs: los programas de sus 67 lecciones, listos para ejecutar con los datos de Brújula, una tienda de material de montaña que no existe. Además, una chuleta y prácticas nuevas por módulo, y tres plantillas para tus proyectos.

**No sustituye al curso**: las explicaciones, las capturas, los diagramas y los retos que se corrigen están en el campus.

## Lo que necesitas

- [uv](https://docs.astral.sh/uv/getting-started/installation/), que instala Python y las bibliotecas.
- Java 21:
  - macOS: `brew install --cask temurin@21`
  - Ubuntu: `sudo apt install openjdk-21-jre-headless`
  - Otros sistemas: [Temurin 21](https://adoptium.net/temurin/releases/?version=21)
- En Windows, trabaja dentro de [WSL 2](https://learn.microsoft.com/es-es/windows/wsl/install) y sigue los pasos de Ubuntu: Spark necesita programas que Windows no trae.
- Docker, solo para la lección de Kafka.

## Seguir una lección

`preparar.py` crea la carpeta `brujula-spark` con los datos y copia en ella los programas de la lección que elijas. Las órdenes del curso se escriben ahí:

```bash
uv sync
uv run python preparar.py 01-fundamentos/01-introduccion
cd brujula-spark
uv run comprobar.py
uv run ventas_canal.py
```

`comprobar.py` te dice si Java, Spark y los datos están en orden. La primera vez tarda más, porque descarga Delta Lake.

Cada lección tiene su carpeta, con un `README.md` que dice a qué apartado del curso pertenece cada programa. Si la lección usa la terminal, hay también un `ordenes.sh` con sus órdenes, para copiarlas de una en una.

Al preparar otra lección se quitan los programas de la anterior. Los que hayas cambiado se guardan al lado, con el final `.tuyo`. Para empezar de cero, borra `brujula-spark`.

## Módulos

| Módulo | Lecciones | Repaso | Practicar |
| --- | :---: | --- | --- |
| 1. [Fundamentos de Apache Spark](01-fundamentos/) | 4 | [chuleta](01-fundamentos/chuleta.md) | [prácticas](01-fundamentos/practicas/) |
| 2. [Instalación y entorno de trabajo](02-instalacion-entorno/) | 4 | [chuleta](02-instalacion-entorno/chuleta.md) | [prácticas](02-instalacion-entorno/practicas/) |
| 3. [DataFrames: creación, esquema y operaciones básicas](03-dataframes/) | 8 | [chuleta](03-dataframes/chuleta.md) | [prácticas](03-dataframes/practicas/) |
| 4. [Spark SQL](04-sql/) | 7 | [chuleta](04-sql/chuleta.md) | [prácticas](04-sql/practicas/) |
| 5. [Transformaciones avanzadas](05-transformaciones-avanzadas/) | 8 | [chuleta](05-transformaciones-avanzadas/chuleta.md) | [prácticas](05-transformaciones-avanzadas/practicas/) |
| 6. [Rendimiento](06-rendimiento/) | 5 | [chuleta](06-rendimiento/chuleta.md) | [prácticas](06-rendimiento/practicas/) |
| 7. [Tablas abiertas y cargas](07-tablas-abiertas/) | 5 | [chuleta](07-tablas-abiertas/chuleta.md) | [prácticas](07-tablas-abiertas/practicas/) |
| 8. [Structured Streaming](08-streaming/) | 8 | [chuleta](08-streaming/chuleta.md) | [prácticas](08-streaming/practicas/) |
| 9. [Machine learning con MLlib](09-ml/) | 8 | [chuleta](09-ml/chuleta.md) | [prácticas](09-ml/practicas/) |
| 10. [RDDs: Resilient Distributed Datasets](10-rdds/) | 5 | [chuleta](10-rdds/chuleta.md) | [prácticas](10-rdds/practicas/) |
| 11. [Producción](11-produccion/) | 5 | [chuleta](11-produccion/chuleta.md) | [prácticas](11-produccion/practicas/) |

Las prácticas son nuevas: no están en el curso. Cada una tiene el enunciado al principio, unas comprobaciones al final que dicen qué falta y su respuesta en `soluciones/`.

## Lecciones que necesitan algo más

| Lección | Qué necesita |
| --- | --- |
| [Instalación de PySpark](02-instalacion-entorno/01-instalacion/) | Una carpeta tuya: creas el proyecto desde cero |
| [Jupyter, Databricks y Google Colab](02-instalacion-entorno/04-jupyter-databricks/) | VS Code o Jupyter; para Databricks y Colab, una cuenta gratuita |
| [Escritura de datos](07-tablas-abiertas/01-escritura-datos/) | Una base de datos PostgreSQL, solo para el apartado de JDBC |
| [Tablas Iceberg](07-tablas-abiertas/04-tablas-iceberg/) | Su propio entorno, que está en su carpeta |
| [Una API como fuente de datos](07-tablas-abiertas/05-fuente-datos-python/) | La API de existencias abierta en otra terminal |
| [Structured Streaming con Kafka](08-streaming/05-streaming-kafka/) | Docker |
| [Spark Connect](11-produccion/03-spark-connect/) | Dos terminales: servidor y cliente |

Nada de esto cuesta dinero ni necesita claves de pago.

## Plantillas para tus proyectos

- [`cliente-http/`](plantillas/cliente-http/): lee una API con reintentos y registro.
- [`esqueleto-aplicacion/`](plantillas/esqueleto-aplicacion/): una aplicación que lee, limpia y guarda, con su configuración y sus pruebas.
- [`evaluador/`](plantillas/evaluador/): calcula el error de un modelo y lo deja en un informe JSON.

## Comprobar el repositorio

```bash
uv run pytest
uv run python .github/scripts/comprobar_practicas.py
uv run python .github/scripts/comprobar_lecciones.py
```

Son las mismas comprobaciones que ejecuta GitHub con cada cambio.

## Licencia

El código tiene licencia [MIT](LICENSE). Los datos de Brújula son inventados. Las valoraciones de películas de las lecciones de recomendación son [MovieLens](https://grouplens.org/datasets/movielens/), de GroupLens: se descargan de su web y tienen sus propias condiciones de uso.
