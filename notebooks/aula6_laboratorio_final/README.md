# Laboratório final · Preço dinâmico em tempo real (~1h45)

Simulação de um aplicativo de transporte em Belo Horizonte: motoristas circulando, usuários pedindo corridas e um
job Flink SQL que calcula, minuto a minuto, o **multiplicador de preço de cada zona** da cidade e o mostra num mapa.

**Pré-requisito:** o ambiente da Aula 5 (Flink instalado). No Cloud Shell:

```bash
cd ~/streaming && git pull
bash infra/flink.sh instalar   # só se a VM ainda não tem o Flink
bash infra/flink.sh ligar
```

| Tempo | Etapa do notebook `01_preco_dinamico` | Conceito |
|---|---|---|
| 10 min | 1–2 · tabelas e primeiros dados | DDL Kafka, deduplicação com `ROW_NUMBER` |
| 15 min | 3–4 · zonas, oferta e demanda | grade geográfica, janelas tumbling, `COUNT(DISTINCT)` |
| 20 min | 5 · window join e multiplicador | `FULL OUTER` window join, regra de negócio em SQL |
| 15 min | 6–7 · Postgres e job permanente | conector JDBC em modo upsert, sink idempotente, `STATEMENT SET` |
| 15 min | 8–9 · mapa e show no Mineirão | Grafana Geomap, latência de ponta a ponta |
| 30 min | desafios | zonas menores, janelas deslizantes, alertas com `MATCH_RECOGNIZE`, outra fórmula |

## O simulador

```bash
python -m comum.mobilidade          # terminal do Jupyter, pasta ~/notebooks
python -m comum.mobilidade --help   # todas as opções
```

| Opção | Padrão | Efeito |
|---|---|---|
| `--motoristas` | 250 | tamanho da frota |
| `--corridas` | 0.4 | pedidos por segundo fora dos shows |
| `--raio` | 4 | distância máxima (km) do motorista chamado |
| `--evento-a-cada` / `--evento-duracao` | 480 / 180 | show no Mineirão a cada 8 min, por 3 min (0 desliga) |
| `--evento-taxa` | 0.8 | pedidos extras por segundo saindo do Mineirão durante o show |

O primeiro show começa **8 minutos** depois de ligar o simulador. Ligue-o no começo da aula para que o show caia na
Etapa 9.

## Onde ver o resultado

- **Grafana** `http://IP_DA_VM:3000` → *Curso Streaming* → *Laboratório final · Preço dinâmico em BH*.
- **Notebook:** `comum/mapa.py` (`mapa()` e `acompanhar_mapa()`), sem mapa de fundo.
- **Flink** `http://IP_DA_VM:8081`: o job `lab-final-preco-dinamico`.

## Problemas comuns

| Sintoma | O que fazer |
|---|---|
| mapa do Grafana vazio | o job está rodando? (`FlinkSQL.jobs()`); a primeira janela leva ~70 s; o simulador está ligado? |
| mapa sem o fundo da cidade | o navegador está sem acesso aos mapas (rede da instituição); use o mapa do notebook |
| `relation "preco_dinamico" does not exist` | rode a célula da Etapa 6 que cria as tabelas |
| números estranhos depois de mudar o tamanho da zona | `TRUNCATE preco_dinamico, preco_dinamico_historico;` no Postgres |
