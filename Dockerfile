# Ambiente da prova: Python 3.10 + JDK 17 + bibliotecas fixadas em requirements.txt
# Base Debian bookworm fixada: e a ultima versao do Debian com openjdk-17 no repositorio oficial.
FROM python:3.10-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    SPARK_LOCAL_IP=127.0.0.1 \
    PYTHONPATH=/app/src

# JDK 17 (headless) para o Spark; procps porque os scripts do Spark usam `ps`.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jdk-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sf "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/java-17-openjdk \
 && java -version

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
# Normaliza finais de linha (checkout no Windows) e garante o bit de execucao.
RUN find . -name "*.sh" -exec sed -i 's/\r$//' {} + \
 && chmod +x run.sh \
 && python -c "import pyspark, sklearn, pandas, pyarrow; print('pyspark', pyspark.__version__)"

EXPOSE 8000
CMD ["./run.sh", "--help"]
