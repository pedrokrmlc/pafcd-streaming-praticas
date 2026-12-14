# Aula 5 · Flink SQL: roteiro da parte prática (~1h45)

**Pré-requisito:** o ambiente das aulas anteriores ligado, com o Flink instalado e ligado. No Cloud Shell:

```bash
cd ~/pafcd-streaming-praticas && git pull
bash infra/flink.sh instalar   # só na primeira vez: abre a porta 8081 e monta as imagens (~5 min)
bash infra/flink.sh ligar      # sobe o JobManager e o TaskManager
```

Interface web do Flink: `http://IP_DA_VM:8081`.

| Tempo | Lab | O que o aluno vê na prática |
|---|---|---|
| 5 min | Preparação | ligar o Flink, abrir o kernel certo, ligar o gerador |
| 20 min | `01_tabelas_e_consultas_continuas` | tópico Kafka como tabela, DDL, consultas contínuas, changelog (+I, -U, +U), EXPLAIN |
| 35 min | `02_janelas_e_watermark` | `CURRENT_WATERMARK`, TUMBLE, HOP, CUMULATE, trade-off do watermark |
| 25 min | `03_joins_e_cep` | regular join, interval join, pedidos sem pagamento, detecção de força bruta com `MATCH_RECOGNIZE` |
| 20 min | `04_estado_checkpoint_e_exactly_once` | job permanente, upsert-kafka, exactly-once com transações, falha do TaskManager, savepoint |

Os Labs 2 e 3 têm esperas de 2 a 4 minutos, porque janelas só fecham quando o watermark passa.

## Regras de ouro

1. **Kernel "Python 3 (Flink)".** Ao abrir cada notebook, confira no canto superior direito do Jupyter. O kernel
   padrão (Python 3) é o do Spark e não tem PyFlink.
2. **Spark e Flink não rodam juntos.** A VM tem 8 GB. Antes da aula, feche os notebooks do Spark; depois, desligue
   o Flink com `bash infra/flink.sh desligar`.
3. **Um lab por vez.** Ao terminar um lab, feche o kernel (*Kernel → Shut Down Kernel*). Os SELECTs dos Labs 1 a 3
   são cancelados sozinhos quando a célula termina; os jobs permanentes do Lab 4 são cancelados na última célula.
   Para conferir: `FlinkSQL.jobs()` ou a página *Running Jobs* da interface web.
4. **O gerador fica rodando num terminal o tempo todo**, mas cada lab pede uma opção diferente:

| Lab | Comando do gerador (terminal do Jupyter, na pasta `~/notebooks`) |
|---|---|
| 1 | `python -m comum.gerador --taxa 20` |
| 2 | `python -m comum.gerador --taxa 20 --atraso 0.2 --atraso-max 150` |
| 3 e 4 | `python -m comum.gerador --taxa 20 --ataque 0.05` |

## Como o notebook conversa com o Flink

```
Jupyter (kernel Flink, PyFlink)  ──SQL compilado em job──►  JobManager :8081  ──►  TaskManager (4 slots)
         ▲                                                                              │
         └──────────────────── resultado do SELECT (collect) ◄──────────────────────────┘
```

O PyFlink roda no Jupyter só como **cliente**: ele traduz o SQL num job e o envia ao cluster. Quem lê o Kafka e
guarda o estado é o TaskManager. As funções de apoio estão em `comum/flink.py`:

| Função | O que faz |
|---|---|
| `FlinkSQL(nome, checkpoint_s=None)` | abre uma sessão (um `TableEnvironment` apontando para o cluster) |
| `f.sql(...)` | roda DDL (`CREATE TABLE`, `CREATE VIEW`) e comandos como `SHOW TABLES` |
| `f.descrever(t)` / `f.explicar(q)` | `DESCRIBE` da tabela / plano do job com o modo de changelog de cada operador |
| `f.consultar(q, segundos, modo)` | roda um SELECT por N segundos e redesenha o resultado. `modo="tabela"` mostra o estado atual; `modo="changelog"` mostra cada mudança (+I, -U, +U, -D) |
| `f.iniciar(sql)` | envia um `INSERT INTO` ou `STATEMENT SET` como job permanente |
| `FlinkSQL.jobs()` / `cancelar_todos()` | lista / cancela jobs |
| `parar_com_savepoint(job)` / `f.retomar(sp)` | para um job com savepoint / abre uma sessão que retoma a partir dele |
| `FlinkSQL.checkpoints(job)` | resumo dos checkpoints de um job |

## Problemas comuns

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| `ModuleNotFoundError: pyflink` | kernel errado | *Kernel → Change Kernel → Python 3 (Flink)* |
| `cluster_ok()` dá erro de conexão | Flink desligado | `bash infra/flink.sh ligar` no Cloud Shell |
| job fica em `CREATED`, sem slots | jobs antigos ocupando os 4 slots | `FlinkSQL.cancelar_todos()` |
| janela nunca aparece | gerador parado ou com a opção errada | conferir o terminal do gerador |
| TaskManager reinicia sozinho | memória: Spark e Flink juntos | fechar os kernels do Spark |
