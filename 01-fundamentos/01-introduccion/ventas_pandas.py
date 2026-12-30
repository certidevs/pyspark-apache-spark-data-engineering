import pandas as pd

ventas = pd.read_csv("datos/ventas.csv")
totales = ventas.groupby("canal")["importe"].sum().sort_values(ascending=False)
print(totales.round(2))
