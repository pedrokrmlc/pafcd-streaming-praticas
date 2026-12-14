#!/usr/bin/env bash
# Gerencia o cluster Flink da VM (Aula 5 e laboratório final). Rode no Cloud Shell:
#
#   bash infra/flink.sh instalar   # UMA VEZ, em VMs criadas antes da Aula 5 (10 a 15 min)
#   bash infra/flink.sh ligar      # início da aula: sobe JobManager + TaskManager
#   bash infra/flink.sh status     # mostra se o cluster está de pé
#   bash infra/flink.sh desligar   # fim da aula: libera ~2,5 GB de memória da VM
#
# O Flink não sobe sozinho quando a VM liga, para não disputar memória com o Spark.
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/config.sh

COMPOSE="cd /opt/streaming/ambiente && docker compose --profile flink"

case "${1:-}" in
  instalar)
    echo ">> 1/3 Liberando a porta 8081 (interface web do Flink) para o seu IP..."
    az network nsg rule update -g "$RG" --nsg-name "$NSG" -n libera-aluno \
      --destination-port-ranges $PORTAS -o none
    echo ">> 2/3 Atualizando o material na VM..."
    bash infra/atualizar_material.sh || true
    echo ">> 3/3 Reconstruindo o Jupyter (kernel do Flink) e a imagem do Flink. Leva de 10 a 15 minutos..."
    na_vm "$COMPOSE build jupyter jobmanager && $COMPOSE up -d jupyter && echo INSTALACAO CONCLUIDA"
    echo ">> Pronto. Agora rode: bash infra/flink.sh ligar"
    ;;
  ligar)
    echo ">> Subindo o cluster Flink (JobManager + TaskManager)..."
    na_vm "$COMPOSE up -d jobmanager taskmanager && sleep 15 && curl -s localhost:8081/overview"
    echo
    echo ">> Interface web do Flink: http://$(ip_publico):8081"
    echo "   Lembre: não rode notebooks de Spark ao mesmo tempo (a memória da VM não comporta os dois)."
    ;;
  desligar)
    na_vm "$COMPOSE stop jobmanager taskmanager"
    echo ">> Flink desligado. Checkpoints e savepoints continuam salvos no volume flink-dados."
    ;;
  status)
    na_vm "$COMPOSE ps jobmanager taskmanager --format 'table {{.Name}}\t{{.Status}}'; curl -s -m 5 localhost:8081/overview || echo 'Flink fora do ar'"
    ;;
  *)
    echo "Uso: bash infra/flink.sh [instalar|ligar|status|desligar]"
    exit 1
    ;;
esac
