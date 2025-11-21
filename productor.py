# -*- coding: utf-8 -*-
## Librerías

#Procesamiento a los datos
#==============================================================================
import json
import pandas as pd
import pyarrow.parquet as pq
import time
import os
#Base de datos
#!pip install redis
import redis

#Kafka
#==============================================================================
#!apt-get install -y librdkafka-dev
#!pip install confluent-kafka
from confluent_kafka import Producer
from confluent_kafka import Consumer
import time

"""## Ingesta y Procesamiento en Stream (Simulado)

### Funciones
"""

#CReamos una funcion que mande los registros o eventos a kafka
def evento_kafka(event):
    """
    Envía un evento a Kafka como JSON serializado.
    """
    #Se lleva como un JSON y lo tenemos en un try para manejar errores
    try:
        producer.produce(
            TOPIC,
            value=json.dumps(event).encode("utf-8"))
        producer.poll(0)
    except Exception as e:
        print(f"ERROR - No se pudo enviar evento a Kafka: {e}")

#Funcion para simular cada fila del df como si fuera un nuevo registro que entra
def fila_a_evento(row):
    """
    Convierte una fila del DataFrame en un evento GPS simulado.
    Este evento alimentará tanto el flujo OLTP como OLAP del pipeline.
    """
    return {
        #Usaremos PULocationID como ID del vehículo
        "vehiculo_id": int(row.PULocationID),

        #Hora de inicio del servicio
        "tiempo_recogida": row.tpep_pickup_datetime.isoformat(),

        #Hora de finalizacion del servicio
        "tiempo_descarga": row.tpep_dropoff_datetime.isoformat(),

        #Zona Recogida
        "zona_recogida": int(row.PULocationID),
        #Zona Descarga
        "zona_descarga": int(row.DOLocationID),

        #Distancia del viaje
        "distancia_viaje": float(row.trip_distance)}

#Funcion para cargar el dataset
def main(PARQUET_FILE):
    print("...Cargando Parquet...")
    """
    Lee el archivo Parquet y lleva cada registro a Kafka,
    simulando un stream de datos en tiempo real.
    """
    #Columnas sugeridas
    cols = ["tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "PULocationID",
    "DOLocationID"]

    table = pq.read_table(
    f"{PARQUET_FILE}",
    use_threads=True)

    df = table.to_pandas(types_mapper=None)[cols]


    print(f"...Registros cargados: {len(df)}")
    print("...Iniciando envío simulado en streaming...")

    #Recorremos cada fila simulando que entra un nuevo registro
    for row in df.itertuples(index=True):

        #Convertimos la fila del dataset en un registro o evento
        evt = fila_a_evento(row)

        #Enviamos el evento al topic Kafka
        evento_kafka(evt)

        #Pausa para simular streaming real
        time.sleep(DELAY)

    print("STREAM COMPLETADO")

"""### Requerimiento 1: Ingesta y Procesamiento en Stream"""

#Ruta general
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
#Nombre del parquet
PARQUET_FILE = os.path.join(BASE_DIR, "yellow_tripdata_2025-05.parquet")

#Nombre del topic donde se publicarán los eventos de movilidad
TOPIC = "mobility.events"
#Delay entre eventos 10 ms
DELAY = 0.01

#Creamos un productor Kafka
producer = Producer({
    "bootstrap.servers": "kafka:9092",
    "linger.ms": 5,            
    "batch.num.messages": 1000})
print('='*10)
print(PARQUET_FILE)
if __name__ == "__main__":
    main(PARQUET_FILE)

