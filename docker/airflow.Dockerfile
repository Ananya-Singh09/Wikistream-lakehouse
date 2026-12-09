FROM apache/airflow:3.3.2-python3.11

# Spark needs a JVM. Copying Temurin 17 from its official image works on both
# amd64 and arm64 (Apple Silicon) without depending on the base image's Debian version.
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}"

USER airflow

# Pin Airflow itself so installing Spark can't upgrade/downgrade it.
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt

# dbt gets its own virtualenv: its dependencies conflict with Airflow's.
RUN python -m venv /opt/dbt-venv && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-duckdb>=1.9,<2"
