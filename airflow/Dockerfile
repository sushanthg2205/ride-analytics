FROM apache/airflow:2.9.0-python3.11

USER airflow

RUN python -m venv /opt/airflow/ride-venv \
    && /opt/airflow/ride-venv/bin/pip install --no-cache-dir \
    "psycopg[binary]>=3.2,<4" \
    "python-dotenv>=1,<2" \
    "Faker>=30,<40" \
    "pandas>=2.2,<3" \
    "numpy>=1.26,<3" \
    "minio>=7.2,<8" \
    "pyarrow>=15,<20"