FROM python:3.12-slim
WORKDIR /project
RUN pip install --no-cache-dir "psycopg[binary]==3.2.13"
COPY 01_oltp_schema_2.sql generator-.py initial_load.py clickhouse.sql movement_quality.sql etl_run_log.sql benchmark.py ./
CMD ["python", "initial_load.py"]
