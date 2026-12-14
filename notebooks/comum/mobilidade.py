"""Simulador de mobilidade urbana em Belo Horizonte (laboratório final).

Simula motoristas de aplicativo circulando pela cidade e usuários pedindo corridas.
Publica três tópicos no Kafka:

  motoristas_posicoes    posição de cada motorista a cada ~3 s          (chave: motorista_id)
                         {motorista_id, lat, lon, status: livre|ocupado, ts_evento}
  corridas_solicitacoes  um usuário pediu uma corrida                   (chave: corrida_id)
                         {corrida_id, usuario_id, origem_lat, origem_lon,
                          destino_lat, destino_lon, ts_evento}
  corridas_atribuicoes   resultado da busca por motorista               (chave: corrida_id)
                         {corrida_id, motorista_id (ou null), resultado: aceita|sem_motorista,
                          distancia_km, ts_evento}

Como a simulação funciona:
  - Motoristas livres vagam pela cidade. Quando uma corrida é pedida, o motorista livre mais
    próximo (até --raio km) é chamado: fica "ocupado", vai até a origem e depois até o destino,
    onde volta a ficar "livre". Sem motorista no raio, a corrida é perdida (sem_motorista).
  - A demanda se concentra em polos: Savassi, Centro, Pampulha/Mineirão, Barreiro e Venda Nova.
    Savassi e Centro se alternam num ciclo de 12 minutos (como horários de pico).
  - A cada --evento-a-cada segundos acontece um "show no Mineirão": por 3 minutos, uma onda de
    pedidos sai de lá. Os motoristas da região acabam, e o preço dinâmico deveria subir.

Uso (terminal do Jupyter, a partir da pasta notebooks):
  python -m comum.mobilidade
  python -m comum.mobilidade --motoristas 150 --corridas 0.6   # cidade com falta de motoristas
  python -m comum.mobilidade --evento-a-cada 300      # show a cada 5 minutos
"""
from __future__ import annotations

import argparse
import math
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from comum.gerador import SaidaArquivo, SaidaKafka, iso

TOPICOS = ("motoristas_posicoes", "corridas_solicitacoes", "corridas_atribuicoes")

# Retângulo aproximado da área urbana de BH (graus)
LAT_MIN, LAT_MAX = -20.02, -19.80
LON_MIN, LON_MAX = -44.06, -43.88
KM_LAT = 111.0                                 # km por grau de latitude
KM_LON = 111.0 * math.cos(math.radians(19.9))  # km por grau de longitude nesta latitude

# Polos de demanda: nome -> (lat, lon, peso base)
POLOS = {
    "Savassi":            (-19.938, -43.935, 3.0),
    "Centro/Praça Sete":  (-19.919, -43.938, 3.0),
    "Pampulha/Mineirão":  (-19.866, -43.971, 1.0),
    "Barreiro":           (-19.977, -44.015, 1.0),
    "Venda Nova":         (-19.814, -43.955, 1.0),
}
MINEIRAO = POLOS["Pampulha/Mineirão"][:2]


def distancia_km(lat1, lon1, lat2, lon2) -> float:
    return math.hypot((lat1 - lat2) * KM_LAT, (lon1 - lon2) * KM_LON)


class Motorista:
    def __init__(self, idx: int, r: random.Random):
        self.id = f"m-{idx:04d}"
        self.lat = r.uniform(LAT_MIN, LAT_MAX)
        self.lon = r.uniform(LON_MIN, LON_MAX)
        self.rumo = r.uniform(0, 2 * math.pi)  # direção em radianos
        self.fase = "livre"                    # livre | indo (até a origem) | viagem (até o destino)
        self.alvo: tuple | None = None
        self.corrida: dict | None = None
        self.proxima_posicao = 0.0             # instante (time.time) do próximo envio de posição

    @property
    def status(self) -> str:
        return "livre" if self.fase == "livre" else "ocupado"

    def mover(self, dt: float, vel_livre_kmh: float, vel_corrida_kmh: float, r: random.Random):
        if self.fase == "livre":
            # passeio aleatório: muda um pouco de direção a cada passo. De vez em quando o
            # motorista decide rumar para um polo de demanda (como motoristas reais fazem)
            if r.random() < 0.01:
                lat, lon, _ = r.choice(list(POLOS.values()))
                self.rumo = math.atan2((lat - self.lat) * KM_LAT, (lon - self.lon) * KM_LON)
            self.rumo += r.gauss(0, 0.3)
            passo = vel_livre_kmh * dt / 3600
            self.lat += passo * math.sin(self.rumo) / KM_LAT
            self.lon += passo * math.cos(self.rumo) / KM_LON
            # rebate nas bordas para não sair da cidade
            if not LAT_MIN <= self.lat <= LAT_MAX:
                self.lat = min(max(self.lat, LAT_MIN), LAT_MAX)
                self.rumo = -self.rumo
            if not LON_MIN <= self.lon <= LON_MAX:
                self.lon = min(max(self.lon, LON_MIN), LON_MAX)
                self.rumo = math.pi - self.rumo
            return
        # indo até a origem ou em viagem: segue em linha reta até o alvo
        passo = vel_corrida_kmh * dt / 3600
        falta = distancia_km(self.lat, self.lon, *self.alvo)
        if falta <= passo:
            self.lat, self.lon = self.alvo
            if self.fase == "indo":
                self.fase = "viagem"
                self.alvo = (self.corrida["destino_lat"], self.corrida["destino_lon"])
            else:
                self.fase, self.alvo, self.corrida = "livre", None, None
            return
        f = passo / falta
        self.lat += (self.alvo[0] - self.lat) * f
        self.lon += (self.alvo[1] - self.lon) * f


class Cidade:
    def __init__(self, n_motoristas=250, taxa_corridas=0.4, raio_km=4.0, intervalo_posicao=3.0,
                 vel_livre_kmh=20.0, vel_corrida_kmh=60.0, evento_a_cada=480.0, evento_duracao=180.0,
                 evento_taxa=0.8, seed=None):
        self.r = random.Random(seed)
        self.motoristas = [Motorista(i, self.r) for i in range(1, n_motoristas + 1)]
        agora = time.time()
        for m in self.motoristas:  # espalha os envios de posição ao longo do intervalo
            m.proxima_posicao = agora + self.r.uniform(0, intervalo_posicao)
        self.taxa = taxa_corridas
        self.raio = raio_km
        self.intervalo = intervalo_posicao
        self.vel_livre, self.vel_corrida = vel_livre_kmh, vel_corrida_kmh
        self.evento_a_cada, self.evento_duracao, self.evento_taxa = evento_a_cada, evento_duracao, evento_taxa
        self.inicio = agora
        self.em_evento = False

    # ---- demanda ---------------------------------------------------------------
    def _pesos(self, t: float) -> dict:
        """Peso de cada polo no instante t: Savassi e Centro se alternam num ciclo de 12 min."""
        ciclo = math.sin(2 * math.pi * (t - self.inicio) / 720)
        pesos = {nome: p for nome, (_, _, p) in POLOS.items()}
        pesos["Savassi"] *= 1 + 0.8 * ciclo
        pesos["Centro/Praça Sete"] *= 1 - 0.8 * ciclo
        return pesos

    def _ponto_perto(self, lat, lon, sigma_km=0.7):
        return (min(max(lat + self.r.gauss(0, sigma_km / KM_LAT), LAT_MIN), LAT_MAX),
                min(max(lon + self.r.gauss(0, sigma_km / KM_LON), LON_MIN), LON_MAX))

    def _nova_corrida(self, t: float, origem: tuple | None = None) -> dict:
        if origem is None:
            if self.r.random() < 0.8:  # 80% saem de um polo
                pesos = self._pesos(t)
                nome = self.r.choices(list(pesos), weights=list(pesos.values()))[0]
                origem = self._ponto_perto(*POLOS[nome][:2])
            else:
                origem = (self.r.uniform(LAT_MIN, LAT_MAX), self.r.uniform(LON_MIN, LON_MAX))
        # destino: de 2 a 7 km da origem, numa direção qualquer (sem sair da cidade)
        ang, dist = self.r.uniform(0, 2 * math.pi), self.r.uniform(2, 7)
        destino = (min(max(origem[0] + dist * math.sin(ang) / KM_LAT, LAT_MIN), LAT_MAX),
                   min(max(origem[1] + dist * math.cos(ang) / KM_LON, LON_MIN), LON_MAX))
        return {"corrida_id": uuid.uuid4().hex[:12], "usuario_id": f"u-{self.r.randint(1, 5000):04d}",
                "origem_lat": round(origem[0], 6), "origem_lon": round(origem[1], 6),
                "destino_lat": round(destino[0], 6), "destino_lon": round(destino[1], 6)}

    def _atribuir(self, corrida: dict) -> dict:
        o = (corrida["origem_lat"], corrida["origem_lon"])
        livres = [(distancia_km(m.lat, m.lon, *o), m) for m in self.motoristas if m.fase == "livre"]
        perto = [x for x in livres if x[0] <= self.raio]
        if not perto:
            return {"corrida_id": corrida["corrida_id"], "motorista_id": None,
                    "resultado": "sem_motorista", "distancia_km": None}
        d, m = min(perto, key=lambda x: x[0])
        m.fase, m.alvo, m.corrida = "indo", o, corrida
        return {"corrida_id": corrida["corrida_id"], "motorista_id": m.id,
                "resultado": "aceita", "distancia_km": round(d, 2)}

    # ---- um passo da simulação ---------------------------------------------------
    def passo(self, t: float, dt: float):
        """Avança dt segundos e devolve a lista de (topico, chave, evento) a publicar."""
        saida = []
        ts = iso(datetime.fromtimestamp(t, timezone.utc))

        # evento no Mineirão?
        fase = (t - self.inicio) % self.evento_a_cada if self.evento_a_cada > 0 else -1
        em_evento = self.evento_a_cada > 0 and t - self.inicio >= self.evento_a_cada \
            and fase < self.evento_duracao
        if em_evento != self.em_evento:
            self.em_evento = em_evento
            print(time.strftime("%H:%M:%S"),
                  ">>> SHOW NO MINEIRÃO: começa a saída do público" if em_evento
                  else ">>> fim da saída do show no Mineirão", flush=True)

        # novas corridas (processo de Poisson: número de pedidos em dt)
        pedidos = [None] * self._poisson(self.taxa * dt)
        if em_evento:
            pedidos += [MINEIRAO] * self._poisson(self.evento_taxa * dt)
        for origem in pedidos:
            c = self._nova_corrida(t, self._ponto_perto(*origem, 0.4) if origem else None)
            saida.append(("corridas_solicitacoes", c["corrida_id"], {**c, "ts_evento": ts}))
            a = self._atribuir(c)
            saida.append(("corridas_atribuicoes", a["corrida_id"], {**a, "ts_evento": ts}))

        # movimento e posições
        for m in self.motoristas:
            m.mover(dt, self.vel_livre, self.vel_corrida, self.r)
            if t >= m.proxima_posicao:
                m.proxima_posicao = t + self.intervalo
                saida.append(("motoristas_posicoes", m.id,
                              {"motorista_id": m.id, "lat": round(m.lat, 6), "lon": round(m.lon, 6),
                               "status": m.status, "ts_evento": ts}))
        return saida

    def _poisson(self, media: float) -> int:
        # algoritmo de Knuth (média pequena)
        limite, k, p = math.exp(-media), 0, 1.0
        while True:
            p *= self.r.random()
            if p <= limite:
                return k
            k += 1

    def resumo(self) -> str:
        livres = sum(m.fase == "livre" for m in self.motoristas)
        return f"motoristas livres={livres}/{len(self.motoristas)}"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--motoristas", type=int, default=250)
    ap.add_argument("--corridas", type=float, default=0.4, help="pedidos de corrida por segundo (fora o show)")
    ap.add_argument("--raio", type=float, default=4.0, help="km máximos até o motorista")
    ap.add_argument("--intervalo-posicao", type=float, default=3.0, help="segundos entre posições")
    ap.add_argument("--velocidade", type=float, default=60.0, help="km/h do motorista em corrida")
    ap.add_argument("--evento-a-cada", type=float, default=480, help="segundos entre shows; 0 desliga")
    ap.add_argument("--evento-duracao", type=float, default=180)
    ap.add_argument("--evento-taxa", type=float, default=0.8, help="pedidos extras por segundo no show")
    ap.add_argument("--duracao", type=float, default=0, help="segundos; 0 = até Ctrl+C")
    ap.add_argument("--saida", choices=["kafka", "arquivo"], default="kafka")
    ap.add_argument("--dir", default=os.path.expanduser("~/dados/eventos"))
    ap.add_argument("--seed", type=int)
    a = ap.parse_args(argv)

    cidade = Cidade(a.motoristas, a.corridas, a.raio, a.intervalo_posicao, vel_corrida_kmh=a.velocidade,
                    evento_a_cada=a.evento_a_cada, evento_duracao=a.evento_duracao,
                    evento_taxa=a.evento_taxa, seed=a.seed)
    saida = SaidaKafka(os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")) if a.saida == "kafka" \
        else SaidaArquivo(a.dir)

    parar = False
    def _sinal(*_):
        nonlocal parar
        parar = True
    signal.signal(signal.SIGINT, _sinal)
    signal.signal(signal.SIGTERM, _sinal)

    print(f"Simulando {a.motoristas} motoristas e ~{a.corridas:g} corridas/s em BH -> {a.saida}. "
          f"Show no Mineirão a cada {a.evento_a_cada:g} s. Ctrl+C para parar.", flush=True)
    total = {t: 0 for t in TOPICOS}
    inicio = anterior = ultimo_log = time.time()
    while not parar and (a.duracao <= 0 or time.time() - inicio < a.duracao):
        agora = time.time()
        for topico, chave, evento in cidade.passo(agora, agora - anterior):
            saida.enviar(topico, chave, evento)
            total[topico] += 1
        anterior = agora
        if isinstance(saida, SaidaArquivo):
            saida.descarregar()
        if agora - ultimo_log >= 10:
            ultimo_log = agora
            print(time.strftime("%H:%M:%S"), cidade.resumo(),
                  " ".join(f"{t}={n}" for t, n in total.items()), flush=True)
        time.sleep(max(0.0, 1.0 - (time.time() - agora)))
    saida.fechar()
    print("Fim.", total, flush=True)


if __name__ == "__main__":
    sys.exit(main())
