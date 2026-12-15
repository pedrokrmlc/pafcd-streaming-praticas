#!/usr/bin/env bash
# Baixa os conectores do Flink SQL (Kafka, JDBC + driver Postgres) para a pasta indicada.
# Usado tanto na imagem do cluster Flink quanto na do Jupyter (o cliente também precisa deles
# para compilar o SQL).   Uso: bash baixar_jars.sh /pasta/de/destino
set -euo pipefail
DESTINO="$1"
MAVEN="https://repo1.maven.org/maven2"
mkdir -p "$DESTINO"

baixar() {  # baixar caminho1 [caminho2 ...]  -> usa o primeiro que existir
  for caminho in "$@"; do
    if curl -fsSL --retry 3 -o "$DESTINO/$(basename "$caminho")" "$MAVEN/$caminho"; then
      echo "baixado: $(basename "$caminho")"
      return 0
    fi
  done
  echo "ERRO: não consegui baixar nenhuma destas versões: $*" >&2
  return 1
}

# Conector Kafka para Flink 2.2 (versão "fat", com o cliente Kafka embutido)
baixar org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar \
       org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/flink-sql-connector-kafka-5.1.0-2.2.jar

# Conector JDBC (núcleo + dialeto Postgres) e o driver do Postgres
baixar org/apache/flink/flink-connector-jdbc-core/4.1.0-2.2/flink-connector-jdbc-core-4.1.0-2.2.jar
baixar org/apache/flink/flink-connector-jdbc-postgres/4.1.0-2.2/flink-connector-jdbc-postgres-4.1.0-2.2.jar
baixar org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
# O conector JDBC 4.x registra a "linhagem" dos dados (OpenLineage) ao montar o job e
# precisa destas duas bibliotecas (versão definida no pom do conector)
baixar io/openlineage/openlineage-java/1.32.0/openlineage-java-1.32.0.jar
baixar io/openlineage/openlineage-sql-java/1.32.0/openlineage-sql-java-1.32.0.jar
