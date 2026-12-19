FROM apache/airflow:3.0.0-python3.11

USER airflow

RUN pip install --no-cache-dir \
    dbt-snowflake==1.9.1 \
    snowflake-connector-python==3.14.0 \
    boto3==1.36.0 \
    openai==1.65.0 \
    pandas==2.2.3 \
    python-dotenv==1.0.1
