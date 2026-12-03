# -*- coding: utf-8 -*-
"""Consulta la API Citybikes (Bicing Barcelona) y publica cada estacion en Kafka."""
import argparse
import json
import os
import time
from datetime import datetime

import requests
from kafka import KafkaProducer

USUARIO_GITHUB = "Avillalonzs-inacap"

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = "bicing_saturacion_" + USUARIO_GITHUB
CAMPOS = ("station_id", "num_bikes_available",
          "num_docks_available", "last_reported")


def ahora():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def consultar_estaciones():
    respuesta = requests.get(URL, timeout=30)
    respuesta.raise_for_status()
    return respuesta.json()["data"]["stations"]


def publicar(productor, estaciones):
    envios = []
    omitidas = 0
    for estacion in estaciones:
        if any(estacion.get(campo) is None for campo in CAMPOS):
            omitidas += 1
            continue
        registro = dict((campo, estacion[campo]) for campo in CAMPOS)
        registro["station_id"] = str(registro["station_id"])
        futuro = productor.send(
            TOPICO, key=registro["station_id"], value=registro)
        envios.append((registro, futuro))

    productor.flush()
    for registro, futuro in envios:
        meta = futuro.get(timeout=30)
        print("OK topico={} particion={} offset={} station_id={} docks={}".format(
            meta.topic, meta.partition, meta.offset,
            registro["station_id"], registro["num_docks_available"]))
    return len(envios), omitidas


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--intervalo", type=int, default=60,
                        help="segundos entre consultas")
    parser.add_argument("--ciclos", type=int, default=0,
                        help="cantidad de consultas (0 = hasta Ctrl+C)")
    args = parser.parse_args()

    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3)

    ciclo = 0
    try:
        while args.ciclos == 0 or ciclo < args.ciclos:
            ciclo += 1
            print("[{}] Consulta {}".format(ahora(), ciclo))
            try:
                estaciones = consultar_estaciones()
                publicadas, omitidas = publicar(productor, estaciones)
                print("[{}] Consulta {}: {} publicadas, {} omitidas, topico {}".format(
                    ahora(), ciclo, publicadas, omitidas, TOPICO))
            except requests.RequestException as error:
                print("[{}] Error al consultar la API: {}".format(ahora(), error))
            if args.ciclos == 0 or ciclo < args.ciclos:
                time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("Productor detenido por el usuario.")
    finally:
        productor.close()


if __name__ == "__main__":
    main()
