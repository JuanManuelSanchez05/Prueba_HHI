
# 🚚 Sistema de Procesamiento de Datos de Movilidad (Streaming + OLTP + OLAP)

Este proyecto implementa un **pipeline completo de streaming** para procesar datos de movilidad en tiempo real usando:

- **Kafka** (event streaming)
- **Redis** (almacenamiento de estado operativo — OLTP)
- **DuckDB + Parquet** (almacenamiento analítico — OLAP)
- **Python** para Productor, Consumidores y Consultas
- **Docker + Docker Compose** para desplegar la arquitectura

El objetivo es simular una arquitectura de **procesamiento en tiempo real** usada en empresas de movilidad y logística.


---

# Arquitectura del Proyecto

```
                    ┌──────────────────────┐
                    │     productor.py      │
                    │ (simula datos stream) │
                    └───────────┬──────────┘
                                │ JSON
                                ▼
                       ┌──────────────┐
                       │   Kafka       │
                       └──────┬───────┘
               ┌──────────────┼──────────────┐
               │              │               │
               ▼              ▼               ▼
   ┌────────────────┐ ┌─────────────────┐ ┌─────────────────────────┐
   │ consumidor_OLTP │ │ consumidor_OLAP │ │ Consultas_Requerimientos │
   │  (Redis – Hot)  │ │ (DuckDB – Cold) │ │    (consultas OLTP/OLAP) │
   └────────────────┘ └─────────────────┘ └─────────────────────────┘
```

### Componentes

| Componente | Función |
|-----------|---------|
| **productor.py** | Lee un parquet y envía eventos a Kafka |
| **consumidor_OLTP.py** | Consume eventos y actualiza estado operativo por vehículo en Redis |
| **consumidor_OLAP.py** | Consume eventos en batch y construye snapshots Parquet + DuckDB |
| **levanta_app.py** | Inicia automáticamente Productor y Consumidores en paralelo |
| **Consultas_Requerimientos.py** | Permite consultar OLTP (estado final) u OLAP (históricos) |
| **docker-compose.yml** | Levanta Kafka, Zookeeper y Redis |
| **Dockerfile** | Construye la imagen de la aplicación Python |


---

# 1. Cómo ejecutar con Docker Compose

### 1.1 Instalación requerida

- Docker Desktop o Docker Engine
- Docker Compose ≥ v3.8

### 1.2 Levantar Kafka + Redis + Zookeeper

En la carpeta raíz del proyecto (`/app/`):

```
docker-compose up -d
```

Verifica que los servicios están arriba:

```
docker ps
```

Debes ver:

```
zookeeper
kafka
redis
```

---

# 2. Construir y ejecutar la aplicación Python con Dockerfile

Desde la carpeta `/app/`:

### 2.1 Construir imagen

```
docker build -t mobility-app .
```

### 2.2 Ejecutar la aplicación

```
docker run --network=host mobility-app
```

Esto ejecutará automáticamente:

- productor.py  
- consumidor_OLTP.py  
- consumidor_OLAP.py  

El sistema entra en modo “pipeline en ejecución”.

---

# 3. Ejecutar Consultas

Una vez que el pipeline esté activo, abre una terminal separada:

```
python Consultas_Requerimientos.py
```

El programa permite dos tipos de entrada:

---

## **Consulta OLTP (estado actual del vehículo)**  
Ejemplo:

```
234
```

El programa interpretará la entrada como entero y ejecutará:

```
ultimo_viaje(234)
```

Conectándose a Redis para obtener **el último estado del vehículo**.

---

## **Consulta OLAP (históricos DuckDB + Parquet)**  
Para consultas históricas ingresa una sentencia SQL válida.

### **Ejemplo 1: Distancia promedio por día**

```
SELECT DATE(tiempo_recogida) AS dia,
       AVG(distancia_viaje) AS distancia_promedio
FROM mobility_events
GROUP BY dia
ORDER BY dia;
```

### **Ejemplo 2: Viajes entre 09:00 y 10:00 en zona 234**

```
SELECT COUNT(*) AS viajes_en_zona
FROM mobility_events
WHERE zona_recogida = 234
  AND CAST(tiempo_recogida AS TIMESTAMP)::TIME >= TIME '09:00'
  AND CAST(tiempo_descarga AS TIMESTAMP)::TIME <  TIME '10:00';
```

Cada consulta requiere **ejecutar nuevamente** `Consultas_Requerimientos.py` porque es interactivo.

---

# Estructura del Proyecto

```
app/
 ├── productor.py
 ├── consumidor_OLTP.py
 ├── consumidor_OLAP.py
 ├── levanta_app.py
 ├── Consultas_Requerimientos.py
 ├── docker-compose.yml
 ├── Dockerfile
 ├── requirements.txt
 └── yellow_tripdata_2025-05.parquet
```

---

# Notas Finales

- Redis almacena siempre el **último evento** de cada vehículo.
- DuckDB genera snapshots en `/app/Parquet_Store`.
- El pipeline es completamente portable gracias a Docker.
- Las consultas OLAP no interfieren con OLTP porque corren en **procesos separados**.

---

Si deseas un README con diseño más visual o incluir diagramas generados, puedo crearlos también.
