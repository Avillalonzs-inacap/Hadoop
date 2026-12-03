# Evaluación Kafka - Forma C: saturación de estaciones Bicing (Barcelona)

- **Estudiante:** Andrés Villalón
- **Usuario GitHub:** Avillalonzs-inacap
- **Asignatura:** Big Data - INACAP
- **Dashboard Looker Studio:** https://datastudio.google.com/reporting/4f4ce1fb-a0b8-4d1a-a358-10786c990b45

## Flujo

API Citybikes -> productor Python -> Kafka -> Spark Structured Streaming -> JSON -> Spark batch -> indicadores.json -> Google Sheets -> Looker Studio

## Ejecución

Requisitos: contenedores `zookeeper`, `kafka` y `spark-master` del repositorio activos. Todos los comandos se ejecutan en el anfitrión, desde `Evaluacion_Kafka_C/`.

### 1. Entorno Python

La instancia utilizada ya dispone de `requests` y `kafka-python` en Python 3. Si faltan, instalarlas en un entorno virtual:

```bash
python3 -m venv ~/kafka-lab-venv
source ~/kafka-lab-venv/bin/activate
python -m pip install requests kafka-python
```

Comprobar servicios y bibliotecas:

```bash
sudo docker ps --format 'table {{.Names}}\t{{.Status}}'
python3 -c 'import requests, kafka; print("Dependencias OK")'
sudo docker exec spark-master /spark/bin/spark-submit --version
```

### 2. Tópico (3 particiones, replicación 1)

```bash
sudo docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic bicing_saturacion_Avillalonzs-inacap --partitions 3 --replication-factor 1'
sudo docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --describe --topic bicing_saturacion_Avillalonzs-inacap'
```

### 3. Streaming (terminal 1)

```bash
sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
sudo docker exec -it spark-master /spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py streaming
```

### 4. Productor (terminal 2)

```bash
python3 productor_citybikes.py --intervalo 60 --ciclos 3
```

Esperar los micro-lotes en la terminal 1 y detener Spark con Ctrl+C.

### 5. Indicadores (batch)

```bash
sudo docker exec spark-master /spark/bin/spark-submit /tmp/procesamiento_spark.py indicadores
```

### 6. Recuperar resultados

```bash
mkdir -p resultados evidencias
sudo docker exec spark-master bash -c 'cat /tmp/evaluacion_kafka_c/indicadores_json/part-*.json' > resultados/indicadores.json
sudo docker exec spark-master bash -c 'cat /tmp/evaluacion_kafka_c/indicadores_csv/part-*.csv' > ~/indicadores.csv   # solo para Google Sheets
cat resultados/indicadores.json
```

## Criterios de cálculo

- Se considera solo la observación más reciente de cada estación según `last_reported`; en caso de empate, la de mayor offset en Kafka.
- Estación sin espacios libres: `num_docks_available = 0`.
- Porcentaje = sin espacios libres / total analizadas x 100 (2 decimales).
- Si no hay estaciones analizadas, no se genera el JSON ni se informa porcentaje.
- `fecha_calculo` está en UTC.
- El dashboard muestra un corte manual; no se actualiza en tiempo real.
