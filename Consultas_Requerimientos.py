"""
Este script permite:

1. Consultar el último viaje de un vehículo desde Redis (OLTP)
   - Si el usuario ingresa un número → se usa ultimo_viaje()

2. Ejecutar consultas SQL sobre los Parquet generados por el OLAP
   - Si el usuario ingresa una cadena → se interpreta como consulta SQL

IMPORTANTE:
 - Este archivo DEBE ejecutarse en un kernel diferente al consumidor OLAP,
   porque el consumidor OLAP mantiene el archivo DuckDB abierto con escritura.
"""

import subprocess
import duckdb
import pandas as pd
from consumidor_OLTP import ultimo_viaje   
import time
import os

def ejecutar_servicio(nombre_archivo):
    """
    Ejecuta un script Python como proceso independiente.
    Así garantizamos kernels separados y no bloqueamos DuckDB.
    """
    print(f"Lanzando servicio: {nombre_archivo} ...")

    return subprocess.Popen(
        ["python", nombre_archivo],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE)

# Rutas de tus archivos
PRODUCTOR = "productor.py"
CONSUMIDOR_OLTP = "consumidor_OLTP.py"
CONSUMIDOR_OLAP = "consumidor_OLAP.py"

# Ejecutamos en paralelo
p_productor = ejecutar_servicio(PRODUCTOR)
p_oltp = ejecutar_servicio(CONSUMIDOR_OLTP)
p_olap = ejecutar_servicio(CONSUMIDOR_OLAP)

#Obtenemos automaticamente la ruta 
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

#Ruta de los parquet
PARQUET_FOLDER = os.path.join(BASE_DIR, "Parquet_Store")

#Funcion para realizar consultas
def ejecutar_consulta_olap(sql_query:str):
    """
    Ejecuta una sentencia SQL sobre los snapshots Parquet generados por el OLAP.
    """

    print("...Ejecutando consulta SQL en modo OLAP...")

    #Creamos la conexion con duck
    con = duckdb.connect(database=':memory:')

    #Cargamos todos los Parquet como una tabla virtual
    con.execute(f"""
        CREATE VIEW mobility_events AS
        SELECT * FROM read_parquet('{PARQUET_FOLDER}/*.parquet');""")

    #Ejecutamos la consulta ingresada por el usuario
    df = con.execute(sql_query).df()

    print("\nResultado SQL:")
    print(df)

    return df

#Funcion para consultar estado del ultimo viaje de un vehículo
def ejecutar_consulta_oltp(vehiculo_id: int):
    """
    Consulta el último viaje desde Redis para el vehículo especificado.
    """

    print(f"...Consultando último viaje del vehículo {vehiculo_id}...")

    resultado = ultimo_viaje(vehiculo_id)
    
    if resultado:
        print("Resultado OLTP:", resultado)
    else:
        print("No se encontraron datos para ese vehículo.")

    return resultado


#Ejecucion de las funciones

if __name__ == "__main__":

    user_input = input(
        "Ingresa el ID del vehículo para consultar su último viaje\n"
        "O ingresa una sentencia SQL para consultar información histórica\n\n"
        "Entrada: ")

    try:
        # Si se puede convertir a entero es consulta OLTP
        veh_id = int(user_input)
        ejecutar_consulta_oltp(veh_id)

    except ValueError:
        #Si es string asumimos como SQL para histórico
        ejecutar_consulta_olap(user_input)


