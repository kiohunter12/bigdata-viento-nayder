# Guía completa · Examen temperatura · Partes 1 a 4 (20 pts)

## PARTE 1 · Ingesta (5 pts)

**Flujo completo:** Wokwi (sensor) → MQTT → puente → Kafka → Parquet y modelo (Parte 2) → predicción en vivo (Parte 3) → Grafana (Parte 4)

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

**Importante:** deja Wokwi y el puente **corriendo** para juntar historial (la Parte 2 pide unos 10 minutos de datos). Mientras tanto, **cada 30 a 60 segundos** haz clic en el DHT22 de Wokwi y mueve la barra *Temperature* a otro valor: si todos los datos son iguales, el modelo no aprende nada.

> **Si la variable es HUMEDAD**, abre el topic `nayder-humedad-eventos`. **Si es PRESIÓN**, abre `nayder-presion-eventos`.

---


---

<div style="page-break-before:always"></div>

## PARTE 2 · Historial, modelo y comparación (6 pts)

**Qué se pide:** leer lo acumulado en Kafka y guardarlo en Parquet (2 pts) · crear la etiqueta del valor siguiente y dividir 80/20 por tiempo (2 pts) · comparar persistencia contra LinearRegression con RMSE y guardar el modelo (2 pts).

**Requisito:** Wokwi y el puente corriendo desde hace unos 10 minutos, con valores distintos (los moviste).

## PASO 6 · Abrir Jupyter y crear el cuadernillo

**Qué es:** el cuaderno donde se corre todo el código de Spark.

**Cómo:**

1. Navegador: http://localhost:4488 . Si pide contraseña o token: `sintoken`.
2. Botón **+** (Launcher) → **Notebook** → **Python 3**.
3. Clic derecho en la pestaña → **Rename** → `examen_nayder.ipynb`.

**Debe verse:** un cuaderno vacío con una celda.

**Si falla:** la página no abre → Jupyter está apagado (repite el Paso 0).

**Regla para todo lo que sigue:** cada bloque de código de los **Anexos C1 a C8** va en **una celda propia**, se corre con **Shift+Enter**, y se espera a que termine (el `[*]` a la izquierda pasa a un número) antes de pasar a la siguiente. **Una celda = un bloque completo**, no se mezclan.

## PASO 7 · Configuración y Spark (celda C1)

**Qué es:** define los nombres (tu nombre, la variable, el topic de Kafka, las carpetas) y arranca Spark.

**Cómo:** pega el **Anexo C1** completo y Shift+Enter. La primera vez tarda 1 a 2 minutos (descarga el conector de Kafka).

**Debe salir:** una línea parecida a esta:
```
Spark 4.2.0 | topic: nayder-temperatura-eventos | 2026-11-27 10:22:14
```

**Si falla:** `Connection refused` o `kafka:9092` → Kafka apagado (Paso 0).

<div class="cambia" markdown="1">
**Si la variable es HUMEDAD**, en el Anexo C1 cambia **solo esta línea** (la que dice `[CAMBIA]`) y todo lo demás se adapta solo:
```python
VARIABLE = "humedad"
```
**Si la variable es PRESIÓN:**
```python
VARIABLE = "presion"
```
Con eso el topic pasa a `nayder-humedad-eventos` (o `nayder-presion-eventos`), igual al que creaste en el Paso 1.
</div>

## PASO 8 · Kafka → Parquet (celda C2, 2 pts)

**Qué es:** lee todo lo acumulado en el topic y lo guarda en una carpeta Parquet (el historial).

**Cómo:** pega el **Anexo C2** completo y Shift+Enter.

**Debe salir:** el conteo de lecturas (unas 600 si pasaron 10 min), el rango de fechas, cuántos valores distintos hay, y una tabla con las últimas 5 filas:
```
lecturas guardadas en Parquet: 376
valores distintos de temperatura : 18 (si es 1, mueve el sensor en Wokwi)
```

**Si falla:** `valores distintos ... : 1` → no moviste el sensor; muévelo, espera unos minutos y corre la celda otra vez. Conteo `0` → Wokwi o el puente no estaban corriendo.

## PASO 9 · Etiqueta y división 80/20 (celda C3, 2 pts)

**Qué es:** a cada lectura se le pone como etiqueta *la lectura siguiente* (`lead`). Se separa el 80 % más antiguo para entrenar y el 20 % más nuevo para probar. Se divide **por tiempo**, nunca al azar.

**Cómo:** pega el **Anexo C3** completo y Shift+Enter.

**Debe salir:** los tamaños y la comprobación en `True`:
```
total=375 | train=300 | test=75 | max train < min test: True
```

**Si falla:** `max train < min test: False` → algo está desordenado; no sigas, avísame al revisar la celda.

## PASO 10 · Persistencia vs LinearRegression y guardar el modelo (celda C4, 2 pts)

**Qué es:** compara dos formas de adivinar el siguiente valor: (1) *persistencia* = "será igual al actual", (2) *LinearRegression* = un modelo entrenado. Se mide el error con RMSE y MAE, se dice cuál gana y se guarda el modelo.

**Cómo:** pega el **Anexo C4** completo y Shift+Enter.

**Debe salir:** una tabla con 2 filas (`Baseline persistencia` y `LinearRegression`) y el mensaje de cuál gana:
```
>>> LinearRegression NO supera a la persistencia (se reporta tal cual) | RMSE modelo ... vs baseline ...
modelo guardado en: /opt/artifacts/modelo_temperatura_nayder
recarga OK: PipelineModel
```
Se valora que la comparación sea **correcta y honesta**, no que el modelo gane. Si hay pocos datos o casi no varían, es normal que la persistencia gane o empate.

**Si falla:** `modelo guardado` no aparece → mira el error de la celda; lo más común es que C3 no se haya corrido antes.

<div class="cambia" markdown="1">
**Si la variable es HUMEDAD o PRESIÓN:** en C2, C3 y C4 **no cambias nada**. Los tres usan `VARIABLE` y `FEATS = [VARIABLE]`, que salen de la celda C1.
</div>

---

<div style="page-break-before:always"></div>

## PARTE 3 · Inferencia en vivo con foreachBatch (4 pts)

**Qué se pide:** recargar el modelo guardado y aplicarlo a **cada lectura nueva** que llega de Kafka, mostrando la predicción de la lectura siguiente.

**Requisito:** Wokwi diciendo `ENVIADO` y el puente mostrando `forwarded`.

## PASO 11 · Arrancar la inferencia (celda C5)

**Qué es:** abre un stream que lee solo lo nuevo de Kafka y, cada 5 segundos, aplica el modelo y guarda `real` y `prediccion_siguiente`.

**Cómo:** pega el **Anexo C5** completo y Shift+Enter.

**Debe salir:** el mensaje `Inferencia en vivo corriendo...`. Pasados unos 10 segundos, **debajo de la última celda que corriste** (no donde está C5) empiezan a aparecer tablas:
```
--- micro-lote 3 | 10:41:20
|batchId|ts                 |real|prediccion_siguiente|
|3      |2026-11-27 10:41:19|28.5|28.66               |
```

**Si falla:** no salen micro-lotes → mira Wokwi: si dice `FALLO` o `MQTT conectado: NO`, pulsa **Stop** y luego **Play** y espera `ENVIADO`.

## PASO 12 · Evidencia en Parquet (celda C6)

**Qué es:** comprueba que las predicciones se están guardando.

**Cómo:** pega el **Anexo C6** completo y Shift+Enter. Córrela dos o tres veces.

**Debe salir:** `predicciones guardadas: N` con N subiendo (18, 30, 45...) y una tabla con las últimas 8.

**Si falla:** `PATH_NOT_FOUND` → todavía no llegó ningún micro-lote (Wokwi no estaba enviando). Arregla Wokwi (Stop y Play), espera 15 segundos y vuelve a correr.

<div class="cambia" markdown="1">
**Si la variable es HUMEDAD o PRESIÓN:** no cambias nada en C5 ni C6; las columnas `real` y `prediccion_siguiente` y los nombres de carpeta salen de `VARIABLE`.
</div>

---

<div style="page-break-before:always"></div>

## PARTE 4 · Grafana: Pushgateway → Prometheus → Grafana (5 pts)

**Qué se pide:** publicar el valor real y la predicción en el Pushgateway con el job `lambda26_nayder_ml` y las métricas `lambda26_ml_temperatura_real` y `lambda26_ml_temperatura_prediccion_siguiente`; verlas en un panel **Time series** de Grafana; cambiar el valor en Wokwi y ver cómo se mueve.

**Requisito:** haber corrido C1, C2 a C4 (modelo guardado) y **C5** (define `modelo`, `en_vivo` y `P_PRED`). La celda C7 detiene sola el stream de C5 y arranca uno nuevo.

## PASO 13 · Publicar en el Pushgateway (celda C7)

**Qué es:** repite la inferencia de la Parte 3, pero ahora cada micro-lote también envía `real` y `prediccion_siguiente` al Pushgateway.

**Cómo:** pega el **Anexo C7** completo y Shift+Enter.

**Debe salir:** cada 5 segundos, debajo de la última celda corrida:
```
--- micro-lote 3 | 11:27:37 | push OK (200) | real=28.5 prediccion_siguiente=28.66
```

**Si falla:** no salen líneas → Wokwi sin enviar (Stop y Play). Error `Connection refused ... pushgateway` → el Pushgateway está apagado (Paso 0).

## PASO 14 · Comprobar en Prometheus (celda C8)

**Qué es:** pregunta a Prometheus si ya ve las dos métricas.

**Cómo:** espera 20 segundos con C7 corriendo, pega el **Anexo C8** completo y Shift+Enter.

**Debe salir:**
```
lambda26_ml_temperatura_real = 28.5   | job=lambda26_nayder_ml
lambda26_ml_temperatura_prediccion_siguiente = 28.66   | job=lambda26_nayder_ml
```

**Si falla:** `sin datos todavía` → Wokwi no está enviando o no han pasado 15 segundos; arregla Wokwi, espera 20 segundos y repite C8.

<div class="cambia" markdown="1">
**Si la variable es HUMEDAD o PRESIÓN:** en C7 y C8 no cambias nada; las métricas pasan solas a `lambda26_ml_humedad_real` y `lambda26_ml_humedad_prediccion_siguiente` (o `presion`). Solo lo que escribas en Grafana (Paso 15) debe llevar ese nombre.

**Si el enunciado pide otro nombre de job o de métrica**, en C7 cambia **solo estas líneas** de arriba:
```python
JOB      = "nombre_del_job_que_piden"
M_REAL   = "nombre_de_la_metrica_real_que_piden"
M_PRED   = "nombre_de_la_metrica_de_prediccion_que_piden"
```
</div>

## PASO 15 · Panel en Grafana

**Qué es:** el gráfico con la línea del valor real y la de la predicción.

**Cómo:**

1. Navegador: http://localhost:43000 (usuario y clave de tu Grafana).
2. **Dashboards** → **New** → **New dashboard** → **Add visualization** → fuente **Prometheus**.
3. Arriba a la derecha del panel de opciones debe decir **Time series**. Si ves una lista larga de tipos de gráfico, haz clic en el primero, **Time series**.
4. Abajo, consulta **A**: clic en el cuadro **Select metric**, teclea `lambda26_ml_temperatura_real`, haz clic en esa opción y pulsa **Run queries**.
5. **Add query** (abajo): en la consulta **B**, clic en **Select metric**, teclea `lambda26_ml_temperatura_prediccion_siguiente`, clic en la opción, **Run queries**.
6. A la derecha, en **Title**: `Temperatura real vs predicción · nayder`.
7. Arriba del gráfico, clic en **Last 6 hours** → elige **Last 15 minutes**.
8. **Save dashboard** (botón azul arriba a la derecha) → nombre `lambda26 nayder ML` → **Save**.
9. **Back to dashboard** → junto a **Refresh**, la flechita → **5s**.

**Debe verse:** dos líneas, la verde (real) y la amarilla (predicción siguiente):

![Panel Grafana](img/p4_grafana_panel.png)

**Si falla:** el gráfico dice `No data` → C7 no está corriendo o Wokwi no envía; mira la celda C8.

<div class="cambia" markdown="1">
**Si la variable es HUMEDAD**, en los pasos 4, 5 y 6 escribe:
```
lambda26_ml_humedad_real
lambda26_ml_humedad_prediccion_siguiente
Humedad real vs predicción · nayder
```
**Si la variable es PRESIÓN:**
```
lambda26_ml_presion_real
lambda26_ml_presion_prediccion_siguiente
Presión real vs predicción · nayder
```
</div>

## PASO 16 · Cambio en vivo desde Wokwi (se muestra al profesor)

**Qué es:** la prueba de que todo el flujo funciona en tiempo real.

**Cómo:**

1. En Wokwi, clic en el **DHT22**.
2. En **Temperature**, mueve la barra a otro valor, por ejemplo **18** (o **23.6**).
3. Mira Grafana ~30 segundos.

**Debe verse:** las dos líneas se mueven al nuevo valor (la predicción sigue a la real).

<div class="cambia" markdown="1">
**Si la variable es HUMEDAD**, mueve la barra **Humidity** del DHT22 (la de abajo), no la de Temperature.
</div>

**Al terminar** (opcional): en una celda nueva escribe `consulta_p4.stop()` y Shift+Enter.

---

## Si algo se cae durante el examen

- Wokwi dice `FALLO` o `MQTT conectado: NO` → **Stop**, luego **Play**, esperar `ENVIADO`. Dejar la pestaña de Wokwi **visible** (si la pestaña queda oculta, se frena).
- Las tablas del stream aparecen **debajo de la última celda que corriste**, no en la celda que las inició.
- Una celda no arranca → mira el último error, casi siempre falta correr una celda anterior (C1 es la base de todas).
- Orden de las celdas: **C1, C2, C3, C4, C5, C6, C7, C8**. Si reinicias el cuaderno, se vuelve a correr desde C1.
- Si Wokwi no funciona, un productor en Python puede reemplazarlo, pero el enunciado limita la nota a **17**.

---

<div style="page-break-before:always"></div>


## ANEXO A · `sketch.ino`

Pegar en la pestaña **sketch.ino** de Wokwi.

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

## ANEXO B · `diagram.json`

Pegar en la pestaña **diagram.json** de Wokwi.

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

<div style="page-break-before:always"></div>

## ANEXO C · Celdas de Jupyter (cada bloque va en una celda propia)

### ANEXO C1 · Configuración y Spark (Paso 7)

```python
import os, time, json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StringType, DoubleType, LongType
from pyspark.sql.window import Window

# ---- [CAMBIA] nombres propios ----------------------------------------------
TUNOMBRE = "nayder"
VARIABLE = "temperatura"          # si la variante cambia: "humedad", "presion", ...
# ----------------------------------------------------------------------------
TOPIC    = f"{TUNOMBRE}-{VARIABLE}-eventos"
KAFKA    = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
ART      = "/opt/artifacts"
P_HIST   = f"{ART}/{TUNOMBRE}_{VARIABLE}_historial"      # carpeta Parquet
P_MODELO = f"{ART}/modelo_{VARIABLE}_{TUNOMBRE}"          # modelo guardado

spark = (SparkSession.builder
         .appName(f"examen-{VARIABLE}-{TUNOMBRE}")
         .master("local[*]")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
         .config("spark.sql.shuffle.partitions", "3")
         .config("spark.sql.session.timeZone", "America/Lima")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version, "| topic:", TOPIC, "|", time.strftime("%Y-%m-%d %H:%M:%S"))
```

### ANEXO C2 · Kafka a Parquet (Paso 8)

```python
# Contrato del evento (el que publica Wokwi)
esquema = (StructType()
    .add("tipoEvento", StringType()).add("sensorId", StringType())
    .add(VARIABLE, DoubleType())                      # [CAMBIA] si la variable cambia
    .add("origen", StringType()).add("timestamp", LongType()))

crudo = (spark.read.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA)
         .option("subscribe", TOPIC)
         .option("startingOffsets", "earliest").load())

hist = (crudo.select(F.from_json(F.col("value").cast("string"), esquema).alias("e"))
        .select("e.*")
        .filter(F.col(VARIABLE).isNotNull() & F.col("timestamp").isNotNull())
        .filter(F.col("timestamp") > 1_000_000_000_000)          # descarta lecturas sin hora real
        .withColumn("ts", (F.col("timestamp") / 1000).cast("timestamp"))
        .dropDuplicates(["timestamp"])
        .orderBy("ts"))

hist.write.mode("overwrite").parquet(P_HIST)
guardado = spark.read.parquet(P_HIST)
print("lecturas guardadas en Parquet:", guardado.count())
print("desde:", guardado.agg(F.min("ts")).first()[0], "| hasta:", guardado.agg(F.max("ts")).first()[0])
print("valores distintos de", VARIABLE, ":", guardado.select(VARIABLE).distinct().count(), "(si es 1, mueve el sensor en Wokwi)")
guardado.orderBy(F.desc("ts")).show(5, truncate=False)
```

### ANEXO C3 · Etiqueta y 80/20 (Paso 9)

```python
w = Window.orderBy("ts")
sup = (spark.read.parquet(P_HIST)
       .withColumn("label", F.lead(VARIABLE, 1).over(w))        # <- el valor de la siguiente lectura
       .dropna(subset=["label"]))

idx = sup.withColumn("i", F.row_number().over(Window.orderBy("ts")))
n = idx.count(); corte = int(n * 0.8)
train = idx.filter(F.col("i") <= corte).drop("i").cache()
test  = idx.filter(F.col("i") >  corte).drop("i").cache()

tmax, tmin = train.agg(F.max("ts")).first()[0], test.agg(F.min("ts")).first()[0]
print(f"total={n} | train={train.count()} | test={test.count()} | max train < min test: {tmax < tmin}")
sup.select("ts", VARIABLE, "label").orderBy(F.desc("ts")).show(5, truncate=False)
```

### ANEXO C4 · Persistencia vs LinearRegression, guardar modelo (Paso 10)

```python
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator
import pandas as pd

FEATS = [VARIABLE]                                  # [CAMBIA] si usas otra variable

def evaluar(df, pred="prediction"):
    ev = RegressionEvaluator(labelCol="label", predictionCol=pred)
    return {m: round(ev.setMetricName(m).evaluate(df), 4) for m in ["rmse", "mae"]}

res = {}
# 1) Baseline de persistencia
res["Baseline persistencia"] = evaluar(test.withColumn("prediction", F.col(VARIABLE)))

# 2) LinearRegression
pipe = Pipeline(stages=[VectorAssembler(inputCols=FEATS, outputCol="features"),
                        LinearRegression(featuresCol="features", labelCol="label")])
modelo = pipe.fit(train)                            # <- AQUÍ se entrena (solo con train)
res["LinearRegression"] = evaluar(modelo.transform(test))

tabla = pd.DataFrame(res).T
print(tabla)
b, m = tabla.loc["Baseline persistencia", "rmse"], tabla.loc["LinearRegression", "rmse"]
print("\n>>> " + ("LinearRegression SUPERA a la persistencia" if m < b
                   else "LinearRegression NO supera a la persistencia (se reporta tal cual)"),
      f"| RMSE modelo {m} vs baseline {b}")

# 3) Guardar el modelo para la Parte 3
modelo.write().overwrite().save(P_MODELO)
print("modelo guardado en:", P_MODELO)
print("recarga OK:", type(PipelineModel.load(P_MODELO)).__name__)
```

### ANEXO C5 · Inferencia en vivo (Paso 11)

```python
modelo = PipelineModel.load(P_MODELO)                       # recarga el modelo guardado en la Parte 2
P_PRED   = f"{ART}/{TUNOMBRE}_{VARIABLE}_predicciones"       # salida en Parquet (evidencia)
CHK_PRED = f"{ART}/chk_{TUNOMBRE}_{VARIABLE}_pred_{int(time.time())}"   # checkpoint nuevo en cada corrida

# Lecturas NUEVAS de Kafka (solo lo que llegue desde ahora)
en_vivo = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false").load()
           .select(F.from_json(F.col("value").cast("string"), esquema).alias("e")).select("e.*")
           .filter(F.col(VARIABLE).isNotNull() & (F.col("timestamp") > 1_000_000_000_000))
           .withColumn("ts", (F.col("timestamp") / 1000).cast("timestamp")))

def predecir(df, batch_id):
    """Se ejecuta en cada micro-lote: aplica el modelo y guarda real + prediccion de la siguiente lectura."""
    if df.isEmpty():
        return
    out = (modelo.transform(df)
             .select(F.lit(batch_id).alias("batchId"), "ts",
                     F.col(VARIABLE).alias("real"),
                     F.round("prediction", 2).alias("prediccion_siguiente")))
    out.write.mode("append").parquet(P_PRED)
    print(f"--- micro-lote {batch_id} | {time.strftime('%H:%M:%S')}")
    out.show(truncate=False)

consulta = (en_vivo.writeStream.foreachBatch(predecir)
            .option("checkpointLocation", CHK_PRED)
            .trigger(processingTime="5 seconds").start())
print("Inferencia en vivo corriendo. Espera unos 10 segundos y corre la celda siguiente.")
```

### ANEXO C6 · Evidencia Parquet (Paso 12)

```python
time.sleep(10)
pred = spark.read.parquet(P_PRED)
print("predicciones guardadas:", pred.count())
pred.orderBy(F.desc("ts")).show(8, truncate=False)
```

### ANEXO C7 · Publicar al Pushgateway (Paso 13)

```python
import requests

PUSHGATEWAY = os.getenv("PUSHGATEWAY", "http://pushgateway:9091")   # desde el contenedor
PROMETHEUS  = os.getenv("PROMETHEUS",  "http://prometheus:9090")
JOB      = f"lambda26_{TUNOMBRE}_ml"                       # lambda26_nayder_ml
INSTANCE = f"esp32-{TUNOMBRE}"
M_REAL   = f"lambda26_ml_{VARIABLE}_real"                  # lambda26_ml_temperatura_real
M_PRED   = f"lambda26_ml_{VARIABLE}_prediccion_siguiente"  # lambda26_ml_temperatura_prediccion_siguiente

def push(job, instance, metricas):
    cuerpo = "".join(f"{k} {float(v)}\n" for k, v in metricas.items())
    r = requests.put(f"{PUSHGATEWAY}/metrics/job/{job}/instance/{instance}", data=cuerpo, timeout=5)
    r.raise_for_status()
    return r.status_code

# Detener la inferencia de la Parte 3 (si sigue corriendo) para no duplicar
try:
    consulta.stop()
except Exception:
    pass

CHK_P4 = f"{ART}/chk_{TUNOMBRE}_{VARIABLE}_p4_{int(time.time())}"   # checkpoint nuevo

def predecir_y_publicar(df, batch_id):
    if df.isEmpty():
        return
    out = (modelo.transform(df)
             .select(F.lit(batch_id).alias("batchId"), "ts",
                     F.col(VARIABLE).alias("real"),
                     F.round("prediction", 2).alias("prediccion_siguiente")))
    out.write.mode("append").parquet(P_PRED)
    ultima = out.orderBy(F.desc("ts")).first()              # la lectura más reciente del micro-lote
    codigo = push(JOB, INSTANCE, {M_REAL: ultima["real"], M_PRED: ultima["prediccion_siguiente"]})
    print(f"--- micro-lote {batch_id} | {time.strftime('%H:%M:%S')} | push OK ({codigo}) | "
          f"real={ultima['real']} prediccion_siguiente={ultima['prediccion_siguiente']}")

consulta_p4 = (en_vivo.writeStream.foreachBatch(predecir_y_publicar)
               .option("checkpointLocation", CHK_P4)
               .trigger(processingTime="5 seconds").start())
print("Parte 4 corriendo: cada micro-lote publica en el Pushgateway. Espera ~20 s y corre la celda siguiente.")
```

### ANEXO C8 · Comprobar en Prometheus (Paso 14)

```python
time.sleep(20)
for q in [M_REAL, M_PRED]:
    res = requests.get(f"{PROMETHEUS}/api/v1/query", params={"query": q}, timeout=5).json()["data"]["result"]
    if res:
        print(f"{q} = {res[0]['value'][1]}   | job={res[0]['metric'].get('job')}")
    else:
        print(f"{q} -> sin datos todavía (espera 20 s y repite)")
```

