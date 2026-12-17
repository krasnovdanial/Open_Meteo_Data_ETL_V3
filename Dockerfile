FROM apache/airflow:2.10.5-python3.11
COPY pyproject.toml uv.lock /opt/airflow/
COPY src/ /opt/airflow/src/
RUN pip install --no-cache-dir /opt/airflow
