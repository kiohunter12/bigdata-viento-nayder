# Guía · Examen temperatura · PARTE 1: Ingesta (5 pts)

**Flujo:** Wokwi (sensor) → MQTT → puente → Kafka

Tus nombres (con tu nombre en minúsculas, sin tildes ni espacios):

| Cosa | Valor |
|---|---|
| Topic MQTT | `lambda26/nayder/temperatura/lecturas` |
| Topic Kafka | `nayder-temperatura-eventos` |
| `sensorId` | `esp32-nayder` |

**Cómo te califican:** monitor serie con las publicaciones = **2 pts** · mensajes llegando en Kafka UI = **3 pts**.

---

## PASO 0 · Encender todo

**Qué es:** levanta Kafka, Kafka UI, Prometheus, Pushgateway, Grafana, Mosquitto y Jupyter.

**Cómo:** PowerShell, pega esto:
```powershell
cd "D:\c9\acuña\viento"
powershell -ExecutionPolicy Bypass -File scripts\levantar_todo.ps1
```

**Debe salir:** al correr `docker ps`, todo en `Up` o `healthy`.

**Si falla:** copia el mensaje de error completo y léelo; no adivines.

---

## PASO 1 · Crear el topic en Kafka

**Qué es:** la bandeja donde van a llegar los datos del sensor.

**Cómo:** PowerShell, pega esto:
```powershell
cd "D:\c9\acuña\viento"
docker exec lambda26-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nayder-temperatura-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
```

**Debe salir:** `Created topic nayder-temperatura-eventos.`

**Si falla:** `No such container` → Kafka está apagado (haz el Paso 0). `already exists` → no pasa nada.

> **Si la variable es HUMEDAD**, pega este comando completo:
> ```powershell
> docker exec lambda26-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nayder-humedad-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
> ```
> **Si la variable es PRESIÓN**, pega este:
> ```powershell
> docker exec lambda26-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nayder-presion-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
> ```
> Debe salir: `Created topic nayder-humedad-eventos.` (o `nayder-presion-eventos`).

---

## PASO 2 · Comprobar que tu red llega al broker público

**Qué es:** el sensor de Wokwi deja sus mensajes en `test.mosquitto.org`; tu PC debe poder llegar ahí.

**Cómo:** PowerShell:
```powershell
Test-NetConnection test.mosquitto.org -Port 1883
```

**Debe salir:** `TcpTestSucceeded : True` (tarda unos segundos).

**Si falla:** `False` → tu red bloquea el puerto; prueba con datos del celular.

---

## PASO 3 · Armar el sensor en Wokwi (2 pts)

**Qué es:** un ESP32 virtual con un sensor de temperatura que manda un dato por segundo. No necesitas ESP32 real.

**Cómo:**

1. Abre https://wokwi.com/projects/new/esp32
2. Pestaña **`diagram.json`**: Ctrl+A, borra todo y pega el código del **Anexo B**.
3. Pestaña **Library Manager**: botón azul `+`, busca y haz clic en el nombre exacto de estas 3:

    - `PubSubClient` (no `PubSubClient3`)
    - `DHT sensor library` (no la que dice "for ESPx")
    - `ArduinoJson`

4. Pestaña **`sketch.ino`**: Ctrl+A, borra todo y pega el código del **Anexo A**.
5. Botón verde **Play**. Espera de 10 a 30 segundos.

**Debe salir:** una línea por segundo en el monitor serie (el panel negro bajo el ESP32). El `timestamp` tiene **13 dígitos**:
```
ENVIADO {"tipoEvento":"sensor.lectura","sensorId":"esp32-nayder","temperatura":24,"origen":"wokwi","timestamp":1795788426000}
```

Así debe quedar el circuito, las librerías y el monitor:

![Circuito](img/p1_1_circuito_wokwi.png)

![Librerías](img/p1_2_librerias_wokwi.png)

![Monitor serie](img/p1_3_monitor_serie_enviado.png)

**Si falla:**

- Ícono de wifi con una X, o monitor sin líneas → botón **Stop** y luego **Play**.
- `timestamp` sale `5000` → falta la línea `while (time(nullptr) < 100000) delay(200);` en `setup()`.

> **Si la variable es HUMEDAD**, en `sketch.ino` cambia las 3 líneas que dicen `// CAMBIA`. Quedan **exactamente así**:
>
> ```cpp
> const char* TOPIC = "lambda26/nayder/humedad/lecturas";
> float t = dht.readHumidity();
> doc["humedad"] = t;
> ```
>
> **Si la variable es PRESIÓN:** las líneas del topic y del campo quedan `"lambda26/nayder/presion/lecturas"` y `doc["presion"] = t;`. La línea de lectura es distinta (potenciómetro, GPIO 34): revisa el sketch de S07, no lo probé.

---

## PASO 4 · Encender el puente MQTT → Kafka (3 pts)

**Qué es:** el programa que escucha lo que manda Wokwi y lo pasa a Kafka, usando `sensorId` como llave. Es el mismo `bridge_mqtt_kafka.py` del proyecto; **no se edita**, solo se le dan 3 valores.

**Cómo:** **ventana nueva** de PowerShell (se queda corriendo, no la cierres):
```powershell
cd "D:\c9\acuña\viento"
docker compose -f uso-viento/compose.yml exec -e MQTT_HOST=test.mosquitto.org -e MQTT_TOPIC=lambda26/nayder/temperatura/lecturas -e KAFKA_TOPIC_VIENTO=nayder-temperatura-eventos uso-viento python bridge_mqtt_kafka.py
```

**Debe salir:** primero `"status": "connected"`; cuando Wokwi esté corriendo, líneas con `"status": "forwarded"`.

![Puente reenviando](img/p1_4_puente_forwarded.png)

**Si falla:** quedarse en `connected` sin `forwarded` es normal hasta que Wokwi esté corriendo. Si Wokwi corre y no llega nada, en el monitor de Wokwi debe decir `MQTT conectado: SI`.

> **Si la variable es HUMEDAD**, pega este comando completo:
> ```powershell
> docker compose -f uso-viento/compose.yml exec -e MQTT_HOST=test.mosquitto.org -e MQTT_TOPIC=lambda26/nayder/humedad/lecturas -e KAFKA_TOPIC_VIENTO=nayder-humedad-eventos uso-viento python bridge_mqtt_kafka.py
> ```
> **Si la variable es PRESIÓN**, pega este:
> ```powershell
> docker compose -f uso-viento/compose.yml exec -e MQTT_HOST=test.mosquitto.org -e MQTT_TOPIC=lambda26/nayder/presion/lecturas -e KAFKA_TOPIC_VIENTO=nayder-presion-eventos uso-viento python bridge_mqtt_kafka.py
> ```

---

## PASO 5 · Comprobar en Kafka UI

**Qué es:** confirmar que los mensajes llegaron a Kafka.

**Cómo:** abre http://localhost:48085 → **Topics** → `nayder-temperatura-eventos`.

**Debe verse:** el contador `Message Count` subiendo; en **Messages**, mensajes con key `esp32-nayder`.

![Kafka UI](img/p1_5_kafka_ui_topic.png)

**Importante:** deja Wokwi y el puente **corriendo** para juntar historial (la Parte 2 pide unos 10 minutos de datos).

> **Si la variable es HUMEDAD**, abre el topic `nayder-humedad-eventos`. **Si es PRESIÓN**, abre `nayder-presion-eventos`.

---

<div style="page-break-before:always"></div>

## ANEXO A · `sketch.ino` (pegar en la pestaña sketch.ino de Wokwi)

```cpp
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>

#define DHTPIN 4
DHT dht(DHTPIN, DHT22);
WiFiClient net;
PubSubClient mqtt(net);

const char* TOPIC = "lambda26/nayder/temperatura/lecturas";   // CAMBIA: la variable (humedad, presion...)

void setup() {
  Serial.begin(115200);
  dht.begin();
  WiFi.begin("Wokwi-GUEST", "", 6);
  while (WiFi.status() != WL_CONNECTED) delay(200);
  configTime(0, 0, "pool.ntp.org");
  while (time(nullptr) < 100000) delay(200);
  mqtt.setServer("test.mosquitto.org", 1883);
}

void loop() {
  if (!mqtt.connected()) {
    bool ok = mqtt.connect("esp32-nayder-wokwi-01");
    Serial.print("MQTT conectado: ");
    Serial.println(ok ? "SI" : "NO");
  }
  mqtt.loop();
  float t = dht.readTemperature();   // CAMBIA: dht.readHumidity() si es humedad
  if (!isnan(t)) {
    StaticJsonDocument<200> doc;
    doc["tipoEvento"] = "sensor.lectura";
    doc["sensorId"] = "esp32-nayder";
    doc["temperatura"] = t;   // CAMBIA: "humedad" si es humedad
    doc["origen"] = "wokwi";
    doc["timestamp"] = (uint64_t)time(nullptr) * 1000ULL;
    char buf[200];
    serializeJson(doc, buf);
    bool enviado = mqtt.publish(TOPIC, buf);
    Serial.print(enviado ? "ENVIADO " : "FALLO ");
    Serial.println(buf);
  }
  delay(1000);
}
```

Las 3 líneas con `// CAMBIA` son las que dependen de la variable.

## ANEXO B · `diagram.json` (pegar en la pestaña diagram.json de Wokwi)

```json
{
  "version": 1,
  "author": "nayder",
  "editor": "wokwi",
  "parts": [
    { "type": "board-esp32-devkit-c-v4", "id": "esp", "top": 0, "left": 0, "attrs": {} },
    { "type": "wokwi-dht22", "id": "dht1", "top": -57.3, "left": 138.6, "attrs": {} }
  ],
  "connections": [
    [ "esp:TX", "$serialMonitor:RX", "", [] ],
    [ "esp:RX", "$serialMonitor:TX", "", [] ],
    [ "dht1:VCC", "esp:3V3", "red", [ "v0" ] ],
    [ "dht1:GND", "esp:GND.1", "black", [ "v0" ] ],
    [ "dht1:SDA", "esp:4", "green", [ "v0" ] ]
  ],
  "dependencies": {}
}
```

---

*Partes 2, 3 y 4: se agregan cuando se practiquen.*
