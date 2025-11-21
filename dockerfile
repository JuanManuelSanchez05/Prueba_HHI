#Imagen de Python
FROM python:3.10-slim

#Instalamos dependencias del sistema
RUN apt-get update && apt-get install -y \
    build-essential \
    wget \
    curl \
    && rm -rf /var/lib/apt/lists/*

#Creamos carpeta para la app
WORKDIR /app

#Copiamos la app completa
COPY . /app/

#Creamos carpeta para Parquet 
RUN mkdir -p /app/Parquet_Store

#Se instalan dependencias desde requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Comando por defecto: iniciar pipeline
CMD ["python", "levanta_app.py"]