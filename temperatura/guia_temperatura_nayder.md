# Guía de práctica · Examen variante temperatura (nayder)

> Apuntes propios, escritos al practicar. Cada paso lleva: **dónde**, **qué hace**, **comando completo**, **qué debes ver**, **si falla** y **evidencia**.
> Reemplaza `nayder` por tu nombre en minúsculas, sin tildes ni espacios.

Nombres que se usan en todo el examen:

| Cosa | Valor |
|---|---|
| Topic MQTT | `lambda26/nayder/temperatura/lecturas` |
| Topic Kafka | `nayder-temperatura-eventos` |
| `sensorId` | `esp32-nayder` |
| Job Pushgateway (P4) | `lambda26_nayder_ml` |
| Métricas (P4) | `lambda26_ml_temperatura_real` · `lambda26_ml_temperatura_prediccion_siguiente` |

Flujo: `Wokwi (ESP32 + DHT22) → MQTT (test.mosquitto.org) → puente → Kafka`

---

## PARTE 0 · Encender el stack

**Dónde:** PowerShell.

**Comando completo:**
```powershell
cd "D:\c9\acuña\viento"
powershell -ExecutionPolicy Bypass -File scripts\levantar_todo.ps1
```

**Qué debes ver:** `docker ps` con Kafka, Kafka UI, Prometheus, Pushgateway, Grafana, Mosquitto y Jupyter en `Up` o `healthy`.

**Si falla:** pega el mensaje de error completo; no adivines.

**Enlaces:** Jupyter http://localhost:4488 (token `sintoken`) · Kafka UI http://localhost:48085 · Prometheus http://localhost:49090 · Pushgateway http://localhost:49091 · Grafana http://localhost:43000 (admin/admin).

---

## PARTE 1 · Ingesta: Wokwi → MQTT → Kafka (5 pts)

### Paso 1.1 · Crear el topic de Kafka

**Dónde:** PowerShell (ventana nueva).

**Qué hace:** crea la "bandeja" donde caerán los datos (Kafka no crea topics solo).

**Comando completo:**
```powershell
cd "D:\c9\acuña\viento"
docker exec lambda26-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nayder-temperatura-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
```

**Qué debes ver:** `Created topic nayder-temperatura-eventos.`

**Si falla:** `No such container` → Kafka apagado, corre `docker ps`. `already exists` → no pasa nada.

### Paso 1.2 · Comprobar que tu red llega al broker público

**Dónde:** PowerShell.

**Comando completo:**
```powershell
Test-NetConnection test.mosquitto.org -Port 1883
```

**Qué debes ver:** `TcpTestSucceeded : True` (tarda unos segundos).

**Si falla (`False`):** tu red bloquea el puerto 1883; probar con otra red (datos del celular).

### Paso 1.3 · Armar el sensor en Wokwi (2 pts)

**Dónde:** https://wokwi.com/projects/new/esp32 (no hace falta ESP32 real; es simulado).

**Qué hace:** simula un ESP32 con un sensor DHT22 que manda la temperatura cada segundo.

**a) Circuito:** pestaña `diagram.json` → Ctrl+A → borrar → pegar el código del **Anexo B** (al final de esta guía). Deben aparecer el DHT22 y 3 cables (VCC→3V3, GND→GND, SDA→GPIO 4).

**Así debe quedar:**

![Circuito en Wokwi](img/p1_1_circuito_wokwi.png)

**b) Librerías:** pestaña `Library Manager` → botón azul `+` → buscar, y hacer clic en el resultado EXACTO:
- `PubSubClient` (no `PubSubClient3` ni `MQTTPubSubClient`)
- `DHT sensor library` (no `... for ESPx`)
- `ArduinoJson`

Deben quedar las 3 en "Installed Libraries".

**Así debe quedar:**

![Librerías instaladas](img/p1_2_librerias_wokwi.png)

**c) Programa:** pestaña `sketch.ino` → Ctrl+A → borrar → pegar el código del **Anexo A** (al final de esta guía).

**d) Ejecutar:** botón verde **Play**. Esperar de 10 a 30 segundos (espera la hora de internet).

**Qué debes ver** en el monitor serie, una línea por segundo:
```
ENVIADO {"tipoEvento":"sensor.lectura","sensorId":"esp32-nayder","temperatura":24,"origen":"wokwi","timestamp":1795788426000}
```
El `timestamp` debe tener 13 dígitos. Si sale `5000`, falta la línea `while (time(nullptr) < 100000) delay(200);` en `setup()`.

**Si falla:** el ícono de wifi con una X o el monitor sin líneas → botón **Stop** y luego **Play**. A veces el wifi de Wokwi tarda o falla una vez.

**Así debe quedar (evidencia de 2 pts):** monitor serie con una línea `ENVIADO` por segundo y `timestamp` de 13 dígitos.

![Monitor serie de Wokwi](img/p1_3_monitor_serie_enviado.png)

### Paso 1.4 · Puente MQTT → Kafka (3 pts)

**Dónde:** PowerShell, **ventana nueva** (se queda corriendo; no la cierres).

**Qué hace:** escucha el buzón MQTT y reenvía cada mensaje a Kafka, usando `sensorId` como llave. Es el mismo `bridge_mqtt_kafka.py` del proyecto de viento; solo cambian 3 variables de entorno (no se edita el archivo).

**Comando completo:**
```powershell
$Host.UI.RawUI.WindowTitle = "6 PUENTE TEMPERATURA"
cd "D:\c9\acuña\viento"
docker compose -f uso-viento/compose.yml exec -e MQTT_HOST=test.mosquitto.org -e MQTT_TOPIC=lambda26/nayder/temperatura/lecturas -e KAFKA_TOPIC_VIENTO=nayder-temperatura-eventos uso-viento python bridge_mqtt_kafka.py
```

**Qué debes ver:** primero `"status": "connected"`; apenas Wokwi publique, líneas con `"status": "forwarded"`, `"kafkaTopic": "nayder-temperatura-eventos"`, `"sensorId": "esp32-nayder"` y `offset` subiendo.

**Así debe quedar:**

![Puente reenviando a Kafka](img/p1_4_puente_forwarded.png)

**Si falla:** quedarse en `connected` sin `forwarded` es normal hasta que Wokwi esté corriendo. Si Wokwi corre y no llega nada, mirar en el monitor de Wokwi que diga `MQTT conectado: SI`.

### Paso 1.5 · Comprobar en Kafka UI

**Dónde:** http://localhost:48085 → Topics → `nayder-temperatura-eventos`.

**Qué debes ver:** `Message Count` creciendo; en `Messages`, mensajes con key `esp32-nayder`.

**Así debe quedar (evidencia de 3 pts):** el topic con `Message Count` creciendo.

![Kafka UI con el topic](img/p1_5_kafka_ui_topic.png)

**Importante:** dejar Wokwi y la terminal del puente **corriendo** para acumular historial (P2 pide ~10 min, unas 600 lecturas).

---

*(Las partes 2, 3 y 4 se agregan cuando se practiquen.)*


---

<div style="page-break-before:always"></div>

## ANEXO A · `sketch.ino` completo (Wokwi)

Pestaña `sketch.ino` → Ctrl+A → borrar → pegar. Si cambia el nombre o la variable, ver la guía genérica.

```cpp
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>

#define DHTPIN 4
DHT dht(DHTPIN, DHT22);
WiFiClient net;
PubSubClient mqtt(net);

const char* TOPIC = "lambda26/nayder/temperatura/lecturas";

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
  float t = dht.readTemperature();
  if (!isnan(t)) {
    StaticJsonDocument<200> doc;
    doc["tipoEvento"] = "sensor.lectura";
    doc["sensorId"] = "esp32-nayder";
    doc["temperatura"] = t;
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

## ANEXO B · `diagram.json` completo (Wokwi)

Pestaña `diagram.json` → Ctrl+A → borrar → pegar.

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
