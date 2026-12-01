# Aula 4 · Spark Structured Streaming: roteiro da parte prática (~1h45)

**Pré-requisito:** o mesmo ambiente da Aula 3, ligado (`bash infra/ligar.sh` no Cloud Shell).
Não é preciso instalar nada: o Jupyter já tem PySpark 4.0 e o conector Spark–Kafka.

| Tempo | Lab | O que o aluno vê na prática |
|---|---|---|
| 5 min | Preparação | atualizar o material, ligar o gerador de eventos |
| 20 min | `01_primeiro_stream` | tópico Kafka como DataFrame infinito, micro-batches, output modes, Spark UI |
| 35 min | `02_janelas_e_watermark` | event time × processing time, janelas, watermark, estado |
| 25 min | `03_joins` | joins stream-static, stream-stream inner e left outer |
| 20 min | `04_estado_checkpoint_e_exactly_once` | deduplicação, checkpoint, exactly-once × at-least-once |

Os Labs 2 e 3 têm esperas de 2 a 5 minutos, porque janelas e watermark dependem do tempo passando.
Se o tempo apertar, a Etapa 3 do Lab 4 (escrita no Kafka) pode ficar como exercício para casa.

## Regras de ouro

1. **Um lab por vez.** Cada notebook abre uma sessão Spark de ~1,5 GB, e o Jupyter tem 3,5 GB.
   Ao terminar um lab, rode a última célula (`parar_tudo`) e feche o kernel: *Kernel → Shut Down Kernel*.
2. **O gerador fica rodando num terminal o tempo todo**, mas cada lab pede uma opção diferente:

| Lab | Comando do gerador (terminal do Jupyter, na pasta `~/notebooks`) |
|---|---|
| 1 e 3 | `python -m comum.gerador --taxa 20` |
| 2 | `python -m comum.gerador --taxa 20 --atraso 0.2 --atraso-max 150` |
| 4 | `python -m comum.gerador --taxa 20 --duplicado 0.1` |

Para trocar, aperte Ctrl+C no terminal do gerador e rode o comando novo.

3. **Spark UI:** `http://IP_DA_VM:4040` (ou 4041, 4042... se outra sessão Spark ainda estiver aberta).
   A aba *Structured Streaming* mostra as queries em execução.

## Os eventos

O gerador simula uma loja virtual e publica JSON em 4 tópicos:

| Tópico | Conteúdo | Chave |
|---|---|---|
| `cliques` | usuário viu uma página ou produto | `usuario_id` |
| `pedidos` | usuário comprou um produto | `usuario_id` |
| `pagamentos` | resultado do pagamento, 2 a 60 s depois do pedido; ~8% dos pedidos nunca são pagos | `pedido_id` |
| `logins` | tentativas de login, com ataques de força bruta simulados (usado na Aula 5) | `usuario_id` |

Os esquemas estão em `comum/config.py` (`ESQUEMAS`), e o catálogo de produtos em `comum/catalogo.py`.

## Ao final

```bash
bash infra/desligar.sh     # no Cloud Shell
```

Os checkpoints e as saídas do Lab 4 ficam em `~/dados`, um volume que sobrevive a reinícios.
