# Guía de instalación · Levantar todo en otra PC (después de clonar)

**Para qué sirve:** dejar corriendo en una PC nueva exactamente lo que practicamos: Kafka, Kafka UI, Mosquitto, Prometheus, Pushgateway, Grafana y Jupyter con Spark.

**Cuándo:** hazla **antes** de empezar el examen, en la misma PC donde lo vas a dar. La primera vez descarga mucho (10 a 20 minutos); las siguientes son de 1 a 2 minutos.

**Qué necesita la PC:** Docker Desktop, Git, navegador e internet. Todos los comandos se escriben en **PowerShell**.

---

## PASO 1 · Comprobar que están Docker y Git

**Qué es:** ver que los programas necesarios están instalados.

**Cómo:** abre **PowerShell** (tecla Windows, escribe `powershell`, Enter) y pega:
```powershell
docker --version
docker compose version
git --version
```

**Debe salir:** tres líneas con versiones, por ejemplo `Docker version 27...`, `Docker Compose version v2...`, `git version 2...`.

**Si falla:** `no se reconoce el término 'docker'` → Docker Desktop no está instalado. `no se reconoce 'git'` → Git no está instalado. Instálalos (Docker Desktop: https://www.docker.com/products/docker-desktop , Git: https://git-scm.com/download/win), reinicia PowerShell y repite.

---

## PASO 2 · Abrir Docker Desktop y esperar

**Qué es:** Docker Desktop es el motor que corre todos los contenedores. Tiene que estar **abierto y encendido**.

**Cómo:**

1. Abre **Docker Desktop** desde el menú de Windows.
2. Espera hasta que abajo a la izquierda diga **Engine running** (verde).
3. En PowerShell pega:
```powershell
docker ps
```

**Debe salir:** una tabla (vacía o con contenedores). No debe salir ningún error.

**Si falla:** `error during connect` o `pipe/docker_engine` → Docker Desktop todavía está arrancando o está cerrado. Espera 1 minuto y repite. Si pide aceptar términos o activar WSL2, acepta y reinicia la PC si lo pide.

---

## PASO 3 · Clonar el proyecto

**Qué es:** bajar el proyecto de GitHub a la PC. Se clona en `C:\viento`, una ruta corta y **sin tildes**, porque todos los comandos de la guía del examen usan esa ruta.

**Cómo:** PowerShell, pega esto:
```powershell
cd C:\
git clone https://github.com/kiohunter12/bigdata-viento-nayder.git viento
cd C:\viento
dir
```

**Debe salir:** `Cloning into 'viento'...` y al final `done.`. El `dir` muestra las carpetas `kafka`, `obs`, `pyspark`, `scripts` y `uso-viento`.

**Si falla:** `Could not resolve host` → no hay internet. `already exists and is not an empty directory` → ya habías clonado: entra con `cd C:\viento` y salta al Paso 4.

---

## PASO 4 · Levantar todo

**Qué es:** un script que enciende todo en el orden correcto: Kafka, topics, Mosquitto, Prometheus, Pushgateway, Grafana y Jupyter.

**Cómo:** PowerShell, pega esto y **no lo cierres ni lo interrumpas** hasta que termine:
```powershell
cd C:\viento
powershell -ExecutionPolicy Bypass -File scripts\levantar_todo.ps1
```

**Debe salir:** durante varios minutos aparecen descargas y construcción de imágenes. Al final se imprimen estas direcciones:
```
Jupyter     http://localhost:4488  (token: sintoken)
Kafka UI    http://localhost:48085
Prometheus  http://localhost:49090
Pushgateway http://localhost:49091
Grafana     http://localhost:43000  (admin/admin) -> Dashboards -> Viento Juliaca
```

**Si falla:** el script se detiene en el primer error. Lee la última línea roja:

- `port is already allocated` → otro programa usa ese puerto. Ciérralo, o corre `powershell -ExecutionPolicy Bypass -File scripts\bajar_todo.ps1` y repite el Paso 4.
- `error during connect` → Docker Desktop no está encendido (Paso 2).
- `TLS handshake timeout`, `no such host` o fallo al descargar → internet lento o bloqueado. Repite el Paso 4: reanuda lo que faltó.
- `... is unhealthy` → corre `docker logs lambda26-kafka` y lee el error.

---

## PASO 5 · Verificar que todo está encendido

**Qué es:** confirmar que los 9 contenedores están arriba.

**Cómo:** PowerShell:
```powershell
docker ps --format "table {{.Names}}\t{{.Status}}"
```

**Debe salir:** estos 9 nombres, todos con `Up` (o `Up ... (healthy)`):
```
lambda26-pyspark
lambda26-grafana
lambda26-prometheus
lambda26-pushgateway
lambda26-uso-viento
lambda26-mosquitto
lambda26-kafka-ui
lambda26-kafka-exporter
lambda26-kafka
```

**Si falla:** falta alguno o dice `Restarting` / `Exited` → repite el Paso 4 (no borra nada). Si sigue, `docker logs <nombre del contenedor>` muestra el motivo.

---

## PASO 6 · Abrir las páginas

**Qué es:** comprobar que cada servicio responde en el navegador.

**Cómo:** abre cada dirección en una pestaña nueva:

| Servicio | Dirección | Qué debe verse |
|---|---|---|
| Jupyter | http://localhost:4488 | Pide token: `sintoken`. Muestra las carpetas `u1-viento`, `u2-viento`, `data`, ... |
| Kafka UI | http://localhost:48085 | Panel con el cluster `lambda26` y los topics `viento-eventos` y `alerta-eventos` |
| Prometheus | http://localhost:49090/targets | Todos los targets en **UP** |
| Grafana | http://localhost:43000 | Pide usuario `admin` y clave `admin`; si propone cambiar la clave, **Skip** |
| Pushgateway | http://localhost:49091 | Página con el título *Pushgateway* |

**Si falla:** una página no abre → su contenedor no está arriba (Paso 5).

---

## PASO 7 · Calentar Spark (importante, hazlo antes del examen)

**Qué es:** la primera vez que Spark lee Kafka descarga un conector (1 a 2 minutos). Conviene que eso ya esté hecho cuando empiece el examen.

**Cómo:**

1. En Jupyter (http://localhost:4488) crea un cuaderno: **New → Python 3** (o **+ → Notebook → Python 3**).
2. Pega este bloque y Shift+Enter:
```python
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[*]")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
         .getOrCreate())
print("Spark", spark.version)
```

**Debe salir:** `Spark 4.2.0` (tras 1 a 2 minutos la primera vez).

**Si falla:** error al resolver `org.apache.spark:spark-sql-kafka...` → no hay internet. Repite con internet. Cuando termine, cierra el cuaderno de prueba (no hace falta guardarlo).

---

## PASO 8 · Listo para el examen

Con todo arriba, sigue la **Guía completa del examen** desde el **Paso 1** (crear el topic). Los pasos 0 de esa guía ya están hechos.

Lo que necesitas de tu USB para el examen: `sketch.ino` y `diagram.json` (se pegan en Wokwi).

---

## Apagar y volver a encender

**Apagar todo:**
```powershell
cd C:\viento
powershell -ExecutionPolicy Bypass -File scripts\bajar_todo.ps1
```
**Volver a encender:** repite el Paso 4. Los topics y datos de Kafka no se pierden si no borras volúmenes.

## Si se te cae algo en medio del examen

- `docker ps` no muestra uno de los 9 contenedores → repite el Paso 4 (tarda 1 a 2 minutos y no borra nada).
- Jupyter no abre → `docker restart lambda26-pyspark`, espera 20 segundos.
- Kafka UI no abre → `docker restart lambda26-kafka-ui`.
- Grafana no abre → `docker restart lambda26-grafana`.
- Después de reiniciar Jupyter se pierden las variables de las celdas: vuelve a correr desde C1.
