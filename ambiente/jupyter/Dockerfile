# Jupyter Lab + PySpark + ferramentas de linha de comando do Kafka
FROM apache/kafka:4.0.0 AS kafka

FROM python:3.11-slim-bookworm
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl less nano \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# kafka-topics.sh, kafka-console-consumer.sh etc. disponíveis no terminal do Jupyter
COPY --from=kafka /opt/kafka /opt/kafka
ENV PATH=/opt/kafka/bin:$PATH

COPY jupyter/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

RUN useradd -m -u 1000 -s /bin/bash aluno
USER aluno
WORKDIR /home/aluno
ENV SHELL=/bin/bash \
    PYTHONPATH=/home/aluno/notebooks

# Baixa uma vez os conectores Kafka/Postgres do Spark (cache do Ivy dentro da imagem)
COPY --chown=aluno jupyter/warmup.py /tmp/warmup.py
RUN python /tmp/warmup.py

# ---- Flink (Aula 5 e lab final) ----------------------------------------------------------
# O PyFlink exige outra versão do py4j que o PySpark, então ele fica num ambiente Python
# separado (/opt/flinkenv), com um kernel próprio no Jupyter: "Python 3 (Flink)".
USER root
COPY jupyter/requirements-flink.txt /tmp/requirements-flink.txt
COPY flink/baixar_jars.sh /tmp/baixar_jars.sh
RUN python -m venv /opt/flinkenv \
 && /opt/flinkenv/bin/pip install --no-cache-dir -r /tmp/requirements-flink.txt \
 && bash /tmp/baixar_jars.sh "$(/opt/flinkenv/bin/python -c 'import pyflink,os;print(os.path.dirname(pyflink.__file__))')/lib"
USER aluno
RUN /opt/flinkenv/bin/python -m ipykernel install --user --name flink --display-name "Python 3 (Flink)"
ENV FLINK_REST=jobmanager:8081

# O terminal do Jupyter abre um shell de login, e o /etc/profile do Debian redefine o PATH.
# Este arquivo devolve as ferramentas do Kafka ao PATH em todo terminal.
USER root
RUN echo 'export PATH=/opt/kafka/bin:$PATH' > /etc/profile.d/kafka.sh
USER aluno

EXPOSE 8888 4040
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", \
     "--ServerApp.root_dir=/home/aluno/notebooks"]
