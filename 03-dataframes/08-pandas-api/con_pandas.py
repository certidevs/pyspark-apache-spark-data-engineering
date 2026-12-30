import pandas as pd

ventas = pd.read_csv("datos/ventas.csv")
print("Con pandas:")
print(ventas.groupby("canal")["importe"].sum())
