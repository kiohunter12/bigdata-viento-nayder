# Guía genérica · Si cambia la variable (HUMEDAD o PRESIÓN)

**Para qué sirve:** el enunciado puede traer otra variable en vez de temperatura. Esta guía dice **qué cambia, en qué paso y la línea exacta**. Todo lo que **no** aparece aquí **no cambia**.

**Cómo usarla:** sigue la **Guía completa** paso a paso. Cuando llegues a un paso de esta lista, usa la línea de aquí en vez de la de temperatura.

| | Temperatura | **Humedad** | **Presión** |
|---|---|---|---|
| Nombre en minúsculas | `temperatura` | `humedad` | `presion` |
| Topic MQTT | `lambda26/nayder/temperatura/lecturas` | `lambda26/nayder/humedad/lecturas` | `lambda26/nayder/presion/lecturas` |
| Topic Kafka | `nayder-temperatura-eventos` | `nayder-humedad-eventos` | `nayder-presion-eventos` |
| Campo del JSON | `temperatura` | `humedad` | `presion` |
| Métrica real (Grafana) | `lambda26_ml_temperatura_real` | `lambda26_ml_humedad_real` | `lambda26_ml_presion_real` |
| Métrica predicción | `lambda26_ml_temperatura_prediccion_siguiente` | `lambda26_ml_humedad_prediccion_siguiente` | `lambda26_ml_presion_prediccion_siguiente` |

**Los 3 nombres que mandan todo:** el nombre de la variable aparece en el topic MQTT, el topic Kafka y el campo del JSON. Los tres deben decir lo mismo en los 4 lugares donde se usan.

---

## PARTE 1 · Ingesta: qué cambia (4 lugares)

### Lugar 1 · Paso 1: crear el topic en Kafka

PowerShell. **Si es HUMEDAD:**
```powershell
docker exec lambda26-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nayder-humedad-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
```
**Si es PRESIÓN:**
```powershell
docker exec lambda26-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic nayder-presion-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
```
**Debe salir:** `Created topic nayder-humedad-eventos.` (o `nayder-presion-eventos`).

### Lugar 2 · Paso 3: `sketch.ino` en Wokwi

Se cambian **3 líneas**, las que dicen `// CAMBIA` en el sketch.

**Si es HUMEDAD**, las 3 líneas quedan **exactamente así**:
```cpp
const char* TOPIC = "lambda26/nayder/humedad/lecturas";
float t = dht.readHumidity();
doc["humedad"] = t;
```
Para no equivocarte, el **Anexo A** trae el sketch **completo** de humedad, listo para pegar.

**Si es PRESIÓN**, las líneas del topic y del campo quedan así:
```cpp
const char* TOPIC = "lambda26/nayder/presion/lecturas";
doc["presion"] = t;
```
La línea de lectura `float t = ...` es **distinta** (el sensor de presión no es el DHT22). Esa parte **no la probé**: revisa el sketch de la sesión S07 del curso.

**Debe salir** en el monitor serie, con el campo cambiado:
```
ENVIADO {"tipoEvento":"sensor.lectura","sensorId":"esp32-nayder","humedad":40,"origen":"wokwi","timestamp":1795792436000}
```

### Lugar 3 · Paso 4: el puente MQTT → Kafka

**Si es HUMEDAD** (ventana nueva de PowerShell):
```powershell
cd C:\viento
docker compose -f uso-viento/compose.yml exec -e MQTT_HOST=test.mosquitto.org -e MQTT_TOPIC=lambda26/nayder/humedad/lecturas -e KAFKA_TOPIC_VIENTO=nayder-humedad-eventos uso-viento python bridge_mqtt_kafka.py
```
**Si es PRESIÓN:**
```powershell
cd C:\viento
docker compose -f uso-viento/compose.yml exec -e MQTT_HOST=test.mosquitto.org -e MQTT_TOPIC=lambda26/nayder/presion/lecturas -e KAFKA_TOPIC_VIENTO=nayder-presion-eventos uso-viento python bridge_mqtt_kafka.py
```

### Lugar 4 · Paso 5: Kafka UI

Abre http://localhost:48085 → **Topics** → `nayder-humedad-eventos` (o `nayder-presion-eventos`).

---

## PARTE 2 · Historial y modelo: qué cambia (1 línea)

En la celda **C1** (Anexo C1), cambia **solo esta línea**:

**Si es HUMEDAD:**
```python
VARIABLE = "humedad"
```
**Si es PRESIÓN:**
```python
VARIABLE = "presion"
```
Con eso, las celdas **C2, C3 y C4 no se tocan**: el topic, el esquema, la etiqueta `label` y la lista `FEATS` salen solas de `VARIABLE`.

Si el enunciado trae **otro nombre tuyo** (no `nayder`), se cambia en la misma celda C1:
```python
TUNOMBRE = "nayder"
```

## PARTE 3 · Inferencia en vivo: qué cambia (nada)

Las celdas **C5 y C6 no cambian**. Siguen usando `VARIABLE`.

---

## PARTE 4 · Grafana: qué cambia (3 lugares)

### Lugar 1 · Celdas C7 y C8

**No cambian.** Las métricas salen solas de `VARIABLE`: `lambda26_ml_humedad_real` y `lambda26_ml_humedad_prediccion_siguiente` (o `presion`).

Si el enunciado pide **otros nombres de job o de métrica**, en la celda **C7** cambia **solo estas 3 líneas**:
```python
JOB      = "nombre_del_job_que_piden"
M_REAL   = "nombre_de_la_metrica_real_que_piden"
M_PRED   = "nombre_de_la_metrica_de_prediccion_que_piden"
```

### Lugar 2 · Paso 15: consultas del panel en Grafana

**Si es HUMEDAD**, escribe en la consulta A, la consulta B y el título:
```
lambda26_ml_humedad_real
lambda26_ml_humedad_prediccion_siguiente
Humedad real vs predicción · nayder
```
**Si es PRESIÓN:**
```
lambda26_ml_presion_real
lambda26_ml_presion_prediccion_siguiente
Presión real vs predicción · nayder
```

### Lugar 3 · Paso 16: el cambio en vivo

**Si es HUMEDAD**, en Wokwi haz clic en el DHT22 y mueve la barra **Humidity** (la de abajo), **no** la de Temperature.

---

## Resumen: lo que cambia y lo que no

| Cambia | No cambia |
|---|---|
| Comando del topic de Kafka (Paso 1) | Celdas C2, C3, C4, C5, C6 |
| 3 líneas del sketch (Paso 3) | Celdas C7 y C8 (salvo que pidan otros nombres) |
| Comando del puente (Paso 4) | `diagram.json` |
| Topic que abres en Kafka UI (Paso 5) | El puente `bridge_mqtt_kafka.py` |
| 1 línea `VARIABLE = ...` en C1 (Parte 2) | `MQTT_HOST` (siempre `test.mosquitto.org`) |
| Métricas y título en Grafana (Paso 15) | `sensorId` (`esp32-nayder`) |
| Barra que mueves en Wokwi (Paso 16) | |

---

<div style="page-break-before:always"></div>

## ANEXO A · `sketch.ino` completo para HUMEDAD

Pegar en la pestaña **sketch.ino** de Wokwi. Es el mismo sketch de temperatura con las 3 líneas cambiadas (cambio mínimo; no lo he ejecutado).

```cpp
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>

#define DHTPIN 4
DHT dht(DHTPIN, DHT22);
WiFiClient net;
PubSubClient mqtt(net);

const char* TOPIC = "lambda26/nayder/humedad/lecturas";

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
  float t = dht.readHumidity();
  if (!isnan(t)) {
    StaticJsonDocument<200> doc;
    doc["tipoEvento"] = "sensor.lectura";
    doc["sensorId"] = "esp32-nayder";
    doc["humedad"] = t;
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
