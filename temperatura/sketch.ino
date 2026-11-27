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
