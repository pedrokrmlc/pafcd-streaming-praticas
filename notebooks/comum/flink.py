"""Atalhos para usar Flink SQL a partir dos notebooks (kernel "Python 3 (Flink)").

O notebook é só o CLIENTE: ele compila o SQL e envia o job para o cluster Flink
(JobManager + TaskManager, nos containers). Os jobs aparecem na interface web do Flink
(porta 8081), e os resultados de um SELECT voltam para o notebook.

Uso típico:
    from comum.flink import FlinkSQL
    f = FlinkSQL("aula5-lab1")
    f.sql("CREATE TABLE ...")                         # DDL: só registra a tabela
    f.consultar("SELECT ...", segundos=60)              # SELECT contínuo, mostrado ao vivo
    job = f.iniciar("INSERT INTO ... SELECT ...")       # job de longa duração no cluster
    f.jobs()                                            # jobs do cluster
    f.cancelar(job)
"""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.request

FLINK_REST = os.environ.get("FLINK_REST", "jobmanager:8081")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

SIMBOLO = {"INSERT": "+I", "UPDATE_BEFORE": "-U", "UPDATE_AFTER": "+U", "DELETE": "-D"}


def _garantir_openlineage(versao: str = "1.32.0") -> None:
    """O conector JDBC 4.x do Flink precisa das bibliotecas do OpenLineage ao montar o job.
    Imagens montadas antes de 15/12/2026 não as têm: aqui elas são baixadas para ~/.flink_jars
    e entram no classpath do PyFlink pela variável HADOOP_CLASSPATH, que o PyFlink lê ao
    iniciar. Só tem efeito se rodar antes da primeira sessão (FlinkSQL) do kernel."""
    try:
        import glob
        import pyflink
        lib = os.path.join(os.path.dirname(pyflink.__file__), "lib")
        if glob.glob(os.path.join(lib, "openlineage-java-*.jar")):
            return  # a imagem já tem
        destino = os.path.expanduser("~/.flink_jars")
        os.makedirs(destino, exist_ok=True)
        jars = []
        for artefato in ("openlineage-java", "openlineage-sql-java"):
            nome = f"{artefato}-{versao}.jar"
            caminho = os.path.join(destino, nome)
            if not os.path.exists(caminho):
                urllib.request.urlretrieve(
                    f"https://repo1.maven.org/maven2/io/openlineage/{artefato}/{versao}/{nome}", caminho)
            jars.append(caminho)
        atual = os.environ.get("HADOOP_CLASSPATH", "")
        os.environ["HADOOP_CLASSPATH"] = os.pathsep.join([*jars, atual] if atual else jars)
    except Exception as e:  # sem isso só o conector JDBC falha; o resto do Flink funciona
        print(f"aviso: não consegui preparar o OpenLineage para o conector JDBC ({e})")


_garantir_openlineage()


# ---------------------------------------------------------------------------------
# REST do JobManager (listar, cancelar, savepoint)
# ---------------------------------------------------------------------------------
def _rest(metodo: str, caminho: str, corpo: dict | None = None) -> dict:
    dados = json.dumps(corpo).encode() if corpo is not None else None
    req = urllib.request.Request(f"http://{FLINK_REST}{caminho}", data=dados, method=metodo,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        txt = r.read().decode()
    return json.loads(txt) if txt else {}


def cluster_ok() -> bool:
    try:
        o = _rest("GET", "/overview")
        print(f"Flink {o['flink-version']} | TaskManagers: {o['taskmanagers']} | "
              f"slots livres: {o['slots-available']}/{o['slots-total']} | jobs rodando: {o['jobs-running']}")
        return o["taskmanagers"] > 0
    except Exception as e:  # noqa: BLE001
        print(f"Cluster Flink fora do ar em {FLINK_REST}: {e}")
        print("No Cloud Shell, rode: bash infra/flink.sh ligar")
        return False


class FlinkSQL:
    """Sessão de Flink SQL ligada ao cluster."""

    def __init__(self, nome: str = "aula", paralelismo: int = 1, checkpoint_s: int | None = None,
                 local: bool = False, savepoint: str | None = None):
        from pyflink.table import EnvironmentSettings, TableEnvironment
        from pyflink.common import Configuration

        cfg = Configuration()
        if not local:
            host, porta = FLINK_REST.split(":")
            cfg.set_string("execution.target", "remote")
            cfg.set_string("rest.address", host)
            cfg.set_string("rest.port", porta)
        cfg.set_string("parallelism.default", str(paralelismo))
        cfg.set_string("table.exec.source.idle-timeout", "5 s")  # partição parada não trava o watermark
        cfg.set_string("table.local-time-zone", "UTC")
        if checkpoint_s:
            cfg.set_string("execution.checkpointing.interval", f"{checkpoint_s} s")
        if savepoint:
            cfg.set_string("execution.state-recovery.path", savepoint)
        self.nome, self.paralelismo, self.checkpoint_s = nome, paralelismo, checkpoint_s
        self.local, self.savepoint = local, savepoint
        self._ddl: list[str] = []
        self.t_env = TableEnvironment.create(
            EnvironmentSettings.new_instance().in_streaming_mode().with_configuration(cfg).build())
        self._contador = 0

    # ---- configuração ------------------------------------------------------------
    def config(self, chave: str, valor) -> None:
        """Equivale ao SET 'chave' = 'valor' do Flink SQL."""
        self.t_env.get_config().set(chave, str(valor))
        print(f"SET '{chave}' = '{valor}'")

    # ---- DDL e comandos curtos -----------------------------------------------------
    def sql(self, comando: str) -> None:
        """Executa DDL (CREATE/DROP/ALTER), SHOW, DESCRIBE, EXPLAIN... e imprime o resultado."""
        res = self.t_env.execute_sql(comando)
        primeira = comando.strip().split()[0].upper()
        if primeira in ("CREATE", "ALTER", "DROP"):
            self._ddl.append(comando)
        if primeira in ("SHOW", "DESCRIBE", "DESC", "EXPLAIN"):
            res.print()
        else:
            print("OK:", " ".join(comando.split())[:90] + ("..." if len(comando) > 90 else ""))

    def tabelas(self) -> None:
        self.sql("SHOW TABLES")

    def descrever(self, tabela: str) -> None:
        self.sql(f"DESCRIBE {tabela}")

    def explicar(self, consulta: str) -> None:
        """EXPLAIN com o tipo de mudança (changelogMode) que cada operador emite."""
        from pyflink.table.explain_detail import ExplainDetail
        print(self.t_env.explain_sql(consulta, ExplainDetail.CHANGELOG_MODE))

    # ---- jobs de longa duração ---------------------------------------------------------
    def iniciar(self, comando: str, nome: str | None = None) -> str:
        """Envia um INSERT INTO (ou um EXECUTE STATEMENT SET) e devolve o id do job no cluster."""
        self._contador += 1
        self.t_env.get_config().set("pipeline.name", nome or f"{self.nome}-{self._contador}")
        res = self.t_env.execute_sql(comando)
        job = str(res.get_job_client().get_job_id())
        origem = f" a partir do savepoint {self.savepoint}" if self.savepoint else ""
        print(f"job iniciado: {job}{origem}  (acompanhe em http://IP_DA_VM:8081)")
        return job

    def retomar(self, savepoint: str) -> "FlinkSQL":
        """Nova sessão que inicia jobs a partir de um savepoint, com as mesmas tabelas desta.

        A configuração de retomada vale para a sessão inteira, por isso ela é separada:
        os jobs desta sessão original continuam começando do zero.
        """
        nova = FlinkSQL(self.nome + "-retomado", self.paralelismo, self.checkpoint_s,
                        local=self.local, savepoint=savepoint)
        for ddl in self._ddl:
            nova.t_env.execute_sql(ddl)
        print(f"nova sessão com {len(self._ddl)} tabelas recriadas; jobs iniciados nela partem do savepoint")
        return nova

    # ---- SELECT contínuo, mostrado ao vivo -----------------------------------------------
    def consultar(self, consulta: str, segundos: int = 60, intervalo: int = 3, n: int = 15,
                  modo: str = "tabela", ordem: str | None = None, desc: bool = True,
                  nome: str | None = None) -> list:
        """Executa um SELECT no cluster e mostra o resultado AO VIVO por `segundos`.

        modo="tabela":    aplica o changelog e mostra o resultado atual (como uma tabela de banco).
        modo="changelog": mostra as últimas `n` mudanças cruas: +I (insert), -U/+U (update), -D (delete).
        ordem:            coluna para ordenar no modo tabela (desc=True deixa as maiores/recentes no topo).

        Ao final, o job do SELECT é cancelado (um SELECT só existe enquanto alguém lê o resultado).
        Devolve a lista de mudanças recebidas: [(simbolo, {coluna: valor}), ...].
        """
        import pandas as pd
        from IPython.display import clear_output, display

        self._contador += 1
        self.t_env.get_config().set("pipeline.name", nome or f"{self.nome}-select-{self._contador}")
        res = self.t_env.execute_sql(consulta)
        colunas = res.get_table_schema().get_field_names()
        job_id = str(res.get_job_client().get_job_id())
        mudancas: list = []
        inicio = time.time()
        fim = inicio + segundos

        # Tudo que fala com o PyFlink acontece NESTA thread (o PyFlink não aceita duas threads ao
        # mesmo tempo). Para não ficar preso esperando linhas que não chegam, um temporizador
        # cancela o job pela API REST do Flink quando o tempo acaba; a leitura então termina.
        timer = threading.Timer(segundos, lambda: _cancelar_silencioso(job_id))
        timer.daemon = True
        timer.start()

        def desenhar():
            clear_output(wait=True)
            faltam = max(0, int(fim - time.time()))
            print(f"{time.strftime('%H:%M:%S')}  job {job_id}  |  {len(mudancas)} mudanças recebidas  |  "
                  f"ao vivo, faltam {faltam} s")
            if modo == "changelog":
                ult = mudancas[-n:]
                if ult:
                    display(pd.DataFrame([{"op": t, **v} for t, v in ult]))
                else:
                    print("(aguardando a primeira mudança...)")
            else:
                atual = materializar(mudancas)
                if atual:
                    pdf = pd.DataFrame(atual, columns=colunas)
                    if ordem:
                        pdf = pdf.sort_values(ordem, ascending=not desc)
                    print(f"resultado atual: {len(pdf)} linhas")
                    display(pdf.head(n))
                else:
                    print("(aguardando o primeiro resultado...)")

        desenhar()
        ultimo_desenho = time.time()
        try:
            with res.collect() as it:
                for linha in it:
                    tipo = SIMBOLO.get(linha.get_row_kind().name, "?")
                    mudancas.append((tipo, dict(zip(colunas, list(linha)))))
                    if time.time() - ultimo_desenho >= intervalo:
                        desenhar()
                        ultimo_desenho = time.time()
                    if time.time() >= fim:
                        break
        except KeyboardInterrupt:
            print("visualização interrompida")
        except Exception as e:  # noqa: BLE001  (o cancelamento pelo temporizador encerra a leitura assim)
            if time.time() < fim - 1:
                print("a consulta terminou com erro:", str(e).splitlines()[0][:300])
        finally:
            timer.cancel()
            _cancelar_silencioso(job_id)
        desenhar()
        print("job do SELECT cancelado.")
        return mudancas

    # ---- jobs do cluster -----------------------------------------------------------------
    @staticmethod
    def jobs(todos: bool = False) -> list:
        lista = _rest("GET", "/jobs/overview")["jobs"]
        lista.sort(key=lambda j: j["start-time"], reverse=True)
        for j in lista:
            if todos or j["state"] in ("RUNNING", "CREATED", "RESTARTING", "INITIALIZING"):
                dur = j["duration"] // 1000
                print(f"{j['jid']}  {j['state']:10s}  {dur:>5d} s  {j['name']}")
        return lista

    @staticmethod
    def cancelar(job_id: str) -> None:
        _rest("PATCH", f"/jobs/{job_id}?mode=cancel")
        print("cancelamento pedido:", job_id)

    @staticmethod
    def cancelar_todos() -> None:
        for j in _rest("GET", "/jobs/overview")["jobs"]:
            if j["state"] == "RUNNING":
                FlinkSQL.cancelar(j["jid"])

    @staticmethod
    def parar_com_savepoint(job_id: str, espera_s: int = 120) -> str:
        """Para o job tirando um savepoint (estado completo). Devolve o caminho do savepoint."""
        gatilho = _rest("POST", f"/jobs/{job_id}/stop", {"drain": False})["request-id"]
        fim = time.time() + espera_s
        while time.time() < fim:
            st = _rest("GET", f"/jobs/{job_id}/savepoints/{gatilho}")
            if st["status"]["id"] == "COMPLETED":
                op = st.get("operation", {})
                if "failure-cause" in op:
                    raise RuntimeError(op["failure-cause"].get("stack-trace", "falhou")[:500])
                print("savepoint gravado em:", op["location"])
                return op["location"]
            time.sleep(2)
        raise TimeoutError("o savepoint não terminou a tempo")

    @staticmethod
    def checkpoints(job_id: str) -> None:
        c = _rest("GET", f"/jobs/{job_id}/checkpoints")
        cont = c["counts"]
        print(f"checkpoints: completos={cont['completed']} em andamento={cont['in_progress']} "
              f"falhos={cont['failed']}")
        rest = (c.get("latest") or {}).get("restored")
        if rest:
            print(f"restaurado de: {rest['external_path']} ({'savepoint' if rest.get('is_savepoint') else 'checkpoint'})")
        ult = (c.get("latest") or {}).get("completed")
        if ult:
            print(f"último: id={ult['id']} tamanho={ult['state_size'] // 1024} KB "
                  f"duração={ult['end_to_end_duration']} ms caminho={ult['external_path']}")


def _cancelar_silencioso(job_id: str) -> None:
    try:
        _rest("PATCH", f"/jobs/{job_id}?mode=cancel")
    except Exception:  # noqa: BLE001  (job já terminado)
        pass


def materializar(mudancas: list) -> list:
    """Aplica um changelog (+I, -U, +U, -D) e devolve as linhas que existem agora."""
    linhas: list = []
    for tipo, valores in mudancas:
        tupla = tuple(valores.values())
        if tipo in ("+I", "+U"):
            linhas.append(tupla)
        elif tipo in ("-U", "-D"):
            try:
                linhas.remove(tupla)
            except ValueError:
                pass
    return linhas


# ---------------------------------------------------------------------------------
# Tabelas da loja (os mesmos tópicos do gerador usados nas Aulas 3 e 4)
# ---------------------------------------------------------------------------------
# O gerador publica ts_evento como texto ISO ("2026-12-14T13:36:09.123+00:00"). A coluna
# calculada `ts` converte para TIMESTAMP(3) em UTC, e o WATERMARK é declarado sobre ela.
_TS = "ts AS TO_TIMESTAMP(SUBSTRING(ts_evento, 1, 23), 'yyyy-MM-dd''T''HH:mm:ss.SSS')"

COLUNAS_LOJA = {
    "cliques": "evento_id STRING, usuario_id STRING, produto_id STRING, pagina STRING, cidade STRING, ts_evento STRING",
    "pedidos": ("evento_id STRING, pedido_id STRING, usuario_id STRING, produto_id STRING, quantidade INT, "
                "valor DOUBLE, cidade STRING, ts_evento STRING"),
    "pagamentos": "evento_id STRING, pedido_id STRING, metodo STRING, valor DOUBLE, status STRING, ts_evento STRING",
    "logins": "evento_id STRING, usuario_id STRING, sucesso BOOLEAN, pais_ip STRING, ts_evento STRING",
}


def _with_fonte(topico: str, grupo: str, inicio: str) -> str:
    if os.environ.get("FLINK_FONTE") == "arquivo":  # só para testes sem Kafka
        pasta = os.path.join(os.path.expanduser(os.environ.get("FLINK_DADOS", "~/dados")), "eventos", topico)
        return (f"'connector' = 'filesystem', 'path' = 'file://{pasta}', 'format' = 'json', "
                f"'source.monitor-interval' = '2 s'")
    return (f"'connector' = 'kafka', 'topic' = '{topico}', "
            f"'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}', 'properties.group.id' = '{grupo}', "
            f"'scan.startup.mode' = '{inicio}', 'format' = 'json', 'json.ignore-parse-errors' = 'true'")


def ddl_tabela(topico: str, atraso_watermark: str = "5' SECOND", grupo: str = "aula5",
               inicio: str = "latest-offset", nome: str | None = None) -> str:
    """CREATE TABLE de um tópico da loja, com coluna `ts` e watermark (ex.: atraso "1' MINUTE")."""
    return (f"CREATE TABLE {nome or topico} (\n  {COLUNAS_LOJA[topico]},\n  {_TS},\n"
            f"  WATERMARK FOR ts AS ts - INTERVAL '{atraso_watermark}\n) WITH (\n  "
            f"{_with_fonte(topico, grupo, inicio)}\n)")


def criar_tabelas_loja(f: "FlinkSQL", atraso_watermark: str = "5' SECOND", grupo: str = "aula5",
                       inicio: str = "latest-offset", topicos=("cliques", "pedidos", "pagamentos", "logins"),
                       mostrar: bool = False) -> None:
    """Registra as tabelas da loja e a tabela `produtos` (catálogo fixo, para joins)."""
    from comum.catalogo import PRODUTOS
    for t in topicos:
        ddl = ddl_tabela(t, atraso_watermark, grupo, inicio)
        if mostrar:
            print(ddl, end="\n\n")
        f.sql(ddl)
    valores = ", ".join(f"('{p}', '{n.replace(chr(39), chr(39) * 2)}', '{c}', CAST({v} AS DOUBLE))"
                        for p, n, c, v in PRODUTOS)
    f.sql(f"CREATE VIEW produtos (produto_id, nome, categoria, preco) AS VALUES {valores}")
