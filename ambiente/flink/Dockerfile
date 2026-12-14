# Cluster Flink (JobManager e TaskManager usam a mesma imagem) com os conectores do curso
FROM flink:2.2-java17

COPY flink/baixar_jars.sh /tmp/baixar_jars.sh
RUN bash /tmp/baixar_jars.sh /opt/flink/lib

# Pasta de checkpoints e savepoints (volume compartilhado entre JobManager e TaskManager)
RUN mkdir -p /opt/flink/dados && chown -R flink:flink /opt/flink/dados
