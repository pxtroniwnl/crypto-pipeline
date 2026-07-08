# Imagen de Airflow extendida con las dependencias del pipeline.
# Los secretos NUNCA se copian aquí: la llave de GCP entra por volumen
# en runtime (ver docker-compose.yaml).
FROM apache/airflow:3.3.0

COPY requirements.txt /requirements.txt
# Fijar apache-airflow==3.3.0 en el mismo install impide que pip
# "resuelva" un conflicto cambiando la versión del propio Airflow.
RUN pip install --no-cache-dir "apache-airflow==3.3.0" -r /requirements.txt
