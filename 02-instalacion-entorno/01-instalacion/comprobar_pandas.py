try:
    import pyspark.pandas
except ImportError as error:
    mensaje = str(error).split(" from ", maxsplit=1)[0]
    print(f"{type(error).__name__}: {mensaje}")
