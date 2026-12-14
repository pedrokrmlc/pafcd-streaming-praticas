"""Mapa do preço dinâmico desenhado no próprio notebook (matplotlib), lendo o Postgres.

É a alternativa ao painel do Grafana: não precisa de internet para baixar o mapa de fundo,
então a cidade aparece só como coordenadas, com os polos de demanda marcados.
"""
from __future__ import annotations

import math
import os
import time

import matplotlib.pyplot as plt
from matplotlib.colors import Normalize
from matplotlib.patches import Rectangle
from IPython.display import clear_output, display

from comum.mobilidade import LAT_MAX, LAT_MIN, LON_MAX, LON_MIN, POLOS

PG = dict(host=os.environ.get("PG_HOST", "postgres"), dbname="streaming", user="streaming",
          password="streaming")
TAM_ZONA = 0.02  # graus; precisa ser o mesmo tamanho usado no SQL do Flink

SQL_ZONAS = """
SELECT zona_lat, zona_lon, demanda, oferta, multiplicador, janela_inicio
FROM preco_dinamico
WHERE janela_inicio > (now() AT TIME ZONE 'UTC') - interval '3 minutes'
"""
SQL_MOTORISTAS = """
SELECT lat, lon, status FROM motoristas_atual
WHERE ts > (now() AT TIME ZONE 'UTC') - interval '30 seconds'
"""


def ler(sql: str) -> list[tuple]:
    import psycopg
    with psycopg.connect(**PG) as con:
        return con.execute(sql).fetchall()


def desenhar(zonas: list[tuple], motoristas: list[tuple], titulo: str = ""):
    fig, ax = plt.subplots(figsize=(9, 9))
    norma = Normalize(1.0, 3.0)
    cores = plt.get_cmap("YlOrRd")
    for zl, zo, demanda, oferta, mult, _ in zonas:
        x, y = zo * TAM_ZONA, zl * TAM_ZONA
        ax.add_patch(Rectangle((x, y), TAM_ZONA, TAM_ZONA, color=cores(norma(float(mult))),
                               alpha=0.25 + 0.5 * min(demanda, 10) / 10, lw=0))
        if mult > 1:
            ax.text(x + TAM_ZONA / 2, y + TAM_ZONA / 2, f"{mult:.1f}x", ha="center", va="center",
                    fontsize=9, weight="bold")
    for status, cor in (("livre", "tab:blue"), ("ocupado", "0.6")):
        pts = [(lon, lat) for lat, lon, s in motoristas if s == status]
        if pts:
            ax.scatter(*zip(*pts), s=6, c=cor, label=f"{status} ({len(pts)})", zorder=3)
    for nome, (lat, lon, _) in POLOS.items():
        ax.plot(lon, lat, marker="*", ms=12, c="k", zorder=4)
        ax.annotate(nome, (lon, lat), xytext=(6, 6), textcoords="offset points", fontsize=9)
    ax.set_xlim(LON_MIN, LON_MAX)
    ax.set_ylim(LAT_MIN, LAT_MAX)
    ax.set_aspect(1 / math.cos(math.radians(19.9)))  # 1 km tem o mesmo tamanho nos dois eixos
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
    ax.legend(loc="lower right", title="motoristas")
    fig.colorbar(plt.cm.ScalarMappable(norma, cores), ax=ax, shrink=0.6, label="multiplicador")
    ax.set_title(titulo)
    return fig


def mapa():
    """Desenha o estado atual uma vez."""
    zonas, motoristas = ler(SQL_ZONAS), ler(SQL_MOTORISTAS)
    ultima = max((z[5] for z in zonas), default=None)
    fig = desenhar(zonas, motoristas, f"Preço dinâmico — janela de {ultima:%H:%M} UTC" if ultima
                   else "Sem dados ainda: o job está rodando?")
    display(fig)
    plt.close(fig)


def acompanhar_mapa(segundos: int = 180, intervalo: int = 10):
    """Redesenha o mapa a cada `intervalo` segundos, durante `segundos`."""
    fim = time.time() + segundos
    while time.time() < fim:
        clear_output(wait=True)
        mapa()
        print(f"atualiza a cada {intervalo} s; faltam {int(fim - time.time())} s")
        time.sleep(intervalo)
