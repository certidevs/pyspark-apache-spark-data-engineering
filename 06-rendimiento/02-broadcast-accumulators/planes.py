import contextlib
import io


def lineas_del_join(df):
    plan = io.StringIO()
    with contextlib.redirect_stdout(plan):
        df.explain()
    for linea in plan.getvalue().splitlines():
        if "Join" in linea or "Exchange" in linea:
            print(linea)
