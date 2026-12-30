"""Pruebas de preparar.py con un repositorio de mentira."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import preparar  # noqa: E402


@pytest.fixture
def repo(tmp_path, monkeypatch):
    def escribe(ruta: str, texto: str) -> None:
        (tmp_path / ruta).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / ruta).write_text(texto, encoding="utf-8")

    for ruta in ("datos/ratings.csv", "datos/flujo/pedidos/pedidos-01.jsonl", "datos/descargar.py", *(f"entorno/{n}" for n in preparar.COMUNES)):
        escribe(ruta, ruta)
    (tmp_path / "datos/descargar.py").write_text("", encoding="utf-8")
    for ruta in ("README.md", "ordenes.sh", "ventas.py", "tablas/esquema.py", "__pycache__/ventas.pyc"):
        escribe(f"03-dataframes/01-creacion/{ruta}", ruta)
    for ruta in ("README.md", "joins.py"):
        escribe(f"04-sql/03-joins/{ruta}", ruta)
    for ruta in ("README.md", "hola.py"):
        escribe(f"02-instalacion-entorno/01-instalacion/{ruta}", ruta)
    monkeypatch.setattr(preparar, "RAIZ", tmp_path)
    monkeypatch.setattr(preparar, "PROYECTO", tmp_path / "brujula-spark")
    monkeypatch.setattr(preparar, "ANOTADO", tmp_path / "brujula-spark/.leccion.json")
    return tmp_path


COMUN = ["almacen.py", "compose.yaml", "comprobar.py", "datos/flujo/pedidos/pedidos-01.jsonl", "datos/ratings.csv"]


def hay(repo: Path) -> list[str]:
    proyecto = repo / "brujula-spark"
    return sorted(p.relative_to(proyecto).as_posix() for p in proyecto.rglob("*") if p.is_file() and p.name != ".leccion.json")


def test_crea_el_proyecto_con_los_datos_y_la_leccion(repo):
    assert preparar.main(["03-dataframes/01-creacion/"]) == 0
    assert hay(repo) == sorted([*COMUN, "tablas/esquema.py", "ventas.py"])


def test_al_cambiar_de_leccion_quita_la_anterior(repo):
    preparar.main(["03-dataframes/01-creacion"])
    preparar.main(["04-sql/03-joins"])
    assert hay(repo) == sorted([*COMUN, "joins.py"])
    assert not (repo / "brujula-spark/tablas").exists()


def test_lo_que_ha_cambiado_el_alumno_se_guarda_siempre(repo, capsys):
    programa = repo / "brujula-spark/ventas.py"
    for version in ("la primera", "la segunda"):
        preparar.main(["03-dataframes/01-creacion"])
        programa.write_text(version, encoding="utf-8")
    preparar.main(["04-sql/03-joins"])
    assert not programa.exists()
    assert programa.with_name("ventas.py.tuyo").read_text(encoding="utf-8") == "la primera"
    assert programa.with_name("ventas.py.tuyo-2").read_text(encoding="utf-8") == "la segunda"
    assert "ventas.py.tuyo-2" in capsys.readouterr().out


def test_un_fichero_escrito_a_mano_antes_de_preparar_tampoco_se_pierde(repo):
    programa = repo / "brujula-spark/joins.py"
    preparar.main(["03-dataframes/01-creacion"])
    programa.write_text("mío", encoding="utf-8")
    preparar.main(["04-sql/03-joins"])
    assert programa.read_text(encoding="utf-8") == "joins.py"
    assert programa.with_name("joins.py.tuyo").read_text(encoding="utf-8") == "mío"


def test_las_salidas_del_alumno_no_se_tocan(repo):
    preparar.main(["03-dataframes/01-creacion"])
    salida = repo / "brujula-spark/salida/resultado.csv"
    salida.parent.mkdir()
    salida.write_text("canal,total", encoding="utf-8")
    preparar.main(["04-sql/03-joins"])
    assert salida.read_text(encoding="utf-8") == "canal,total"


def test_dice_donde_seguir_o_que_lecciones_hay(repo, capsys):
    preparar.main(["03-dataframes/01-creacion"])
    assert "03-dataframes/01-creacion/ordenes.sh" in capsys.readouterr().out
    assert preparar.main(["02-instalacion-entorno/01-instalacion"]) == 0
    assert "fuera de este repositorio" in capsys.readouterr().out
    assert preparar.main(["no-existe"]) == 1 and preparar.main([]) == 1
    assert "04-sql/03-joins" in capsys.readouterr().out
