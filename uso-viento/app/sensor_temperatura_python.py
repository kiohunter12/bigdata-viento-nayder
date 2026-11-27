"""Sensor de temperatura simulado en Python (plan B para practicar sin Wokwi).
Publica 1 lectura por segundo al mismo topic MQTT que usaria el ESP32 de Wokwi.
"""
import json
import math
import random
import time
import uuid

import paho.mqtt.client as mqtt

HOST = "test.mosquitto.org"
PORT = 1883
TOPIC = "lambda26/nayder/temperatura/lecturas"

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"temp-py-{uuid.uuid4().hex[:8]}")
client.connect(HOST, PORT, keepalive=60)
client.loop_start()
print(f"Conectado a {HOST}:{PORT}, publicando en {TOPIC}", flush=True)

n = 0
while True:
    temperatura = round(24 + 3 * math.sin(n / 30) + random.uniform(-0.3, 0.3), 1)
    evento = {
        "tipoEvento": "sensor.lectura",
        "sensorId": "esp32-nayder",
        "temperatura": temperatura,
        "origen": "python",
        "timestamp": int(time.time() * 1000),
    }
    client.publish(TOPIC, json.dumps(evento), qos=1)
    print("ENVIADO", json.dumps(evento), flush=True)
    n += 1
    time.sleep(1)
