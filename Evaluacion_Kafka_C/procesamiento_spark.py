# -*- coding: utf-8 -*-
"""Forma C - Saturacion de estaciones Bicing.

Modo streaming:    Kafka -> Spark Structured Streaming -> JSON + consola
Modo indicadores:  JSON capturado -> calculo batch -> JSON y CSV de indicadores

Compatible con Spark 2.4.0 (Python 2.7 o 3).
"""
from __future__ import print_function

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, count, current_timestamp, date_format,
                                   from_json, lit, round as round_,
                                   row_number, sum as sum_, when)
from pyspark.sql.types import (IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)
from pyspark.sql.window import Window

USUARIO_GITHUB = "Avillalonzs-inacap"

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = "bicing_saturacion_" + USUARIO_GITHUB
BASE = "/tmp/evaluacion_kafka_c"
RUTA_EVENTOS = BASE + "/eventos"
RUTA_CHECKPOINT = BASE + "/checkpoint_eventos"
RUTA_CHECKPOINT_CONSOLA = BASE + "/checkpoint_consola"
RUTA_JSON = BASE + "/indicadores_json"
RUTA_CSV = BASE + "/indicadores_csv"

ESQUEMA_MENSAJE = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType())
])

ESQUEMA_EVENTOS = StructType(ESQUEMA_MENSAJE.fields + [
    StructField("kafka_particion", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("fecha_kafka", TimestampType())
])


def crear_sesion(nombre):
    spark = (SparkSession.builder
             .master("local[2]")
             .appName(nombre)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ejecutar_streaming():
    spark = crear_sesion("Bicing_C_Streaming")
    entrada = (spark.readStream
               .format("kafka")
               .option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPICO)
               .option("startingOffsets", "earliest")
               .load())

    eventos = (entrada
               .select(from_json(col("value").cast("string"),
                                 ESQUEMA_MENSAJE).alias("e"),
                       col("partition").alias("kafka_particion"),
                       col("offset").alias("kafka_offset"),
                       col("timestamp").alias("fecha_kafka"))
               .select("e.*", "kafka_particion", "kafka_offset",
                       "fecha_kafka")
               .filter(col("station_id").isNotNull()
                       & col("num_docks_available").isNotNull()
                       & col("last_reported").isNotNull()))

    (eventos.writeStream
     .format("json")
     .outputMode("append")
     .option("path", RUTA_EVENTOS)
     .option("checkpointLocation", RUTA_CHECKPOINT)
     .start())

    (eventos.writeStream
     .format("console")
     .outputMode("append")
     .option("truncate", "false")
     .option("numRows", 10)
     .option("checkpointLocation", RUTA_CHECKPOINT_CONSOLA)
     .start())

    print("STREAMING activo. Topico:", TOPICO, "| Ctrl+C para detener.")
    spark.streams.awaitAnyTermination()


def calcular_indicadores():
    spark = crear_sesion("Bicing_C_Indicadores")
    eventos = spark.read.schema(ESQUEMA_EVENTOS).json(RUTA_EVENTOS)

    # Una sola observacion por estacion: la de mayor last_reported.
    # En caso de empate gana el mensaje mas reciente en Kafka (mayor offset).
    ventana = (Window.partitionBy("station_id")
               .orderBy(col("last_reported").desc(),
                        col("kafka_offset").desc(),
                        col("kafka_particion").desc()))
    ultimas = (eventos
               .withColumn("orden", row_number().over(ventana))
               .filter(col("orden") == 1)
               .drop("orden")
               .cache())

    total = ultimas.count()
    print("=== CALCULO ANALITICO (BATCH) - FORMA C ===")
    print("Observaciones capturadas por streaming:", eventos.count())
    print("Estaciones unicas analizadas:", total)

    if total == 0:
        print("Sin estaciones analizadas: no se informa porcentaje.")
        spark.stop()
        sys.exit(1)

    sin_espacios = sum_(when(col("num_docks_available") == 0, 1).otherwise(0))
    con_espacios = sum_(when(col("num_docks_available") > 0, 1).otherwise(0))

    indicadores = (ultimas
                   .agg(count(lit(1)).alias("total_estaciones"),
                        sin_espacios.alias("estaciones_sin_espacios_libres"),
                        con_espacios.alias("estaciones_con_espacios_libres"))
                   .select(
                       date_format(current_timestamp(),
                                   "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("fecha_calculo"),
                       "total_estaciones",
                       "estaciones_sin_espacios_libres",
                       "estaciones_con_espacios_libres",
                       round_(col("estaciones_sin_espacios_libres") * 100.0
                              / col("total_estaciones"), 2)
                       .alias("porcentaje_estaciones_sin_espacios_libres"))
                   .coalesce(1)
                   .cache())

    # cache: consola, JSON y CSV comparten el mismo corte y la misma fecha
    indicadores.show(truncate=False)
    indicadores.write.mode("overwrite").json(RUTA_JSON)
    indicadores.write.mode("overwrite").option("header", "true").csv(RUTA_CSV)
    print("JSON generado en", RUTA_JSON)
    print("CSV generado en", RUTA_CSV)
    spark.stop()


if __name__ == "__main__":
    modo = sys.argv[1] if len(sys.argv) > 1 else ""
    if modo == "streaming":
        ejecutar_streaming()
    elif modo == "indicadores":
        calcular_indicadores()
    else:
        sys.exit("Uso: procesamiento_spark.py [streaming|indicadores]")
