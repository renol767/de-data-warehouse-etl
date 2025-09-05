FROM apache/airflow:2.9.3

# Copy requirements with proper ownership, then install as 'airflow' user
COPY --chown=airflow:root requirements.txt /requirements.txt
USER airflow
RUN pip install --no-cache-dir -r /requirements.txt
