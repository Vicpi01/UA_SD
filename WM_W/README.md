# WM_W: módulo del clima

WM_W consulta el clima de la ciudad de cada estación de riego (WS), se lo cuenta a CENTRAL por su API REST y,
si hay peligro (helada o lluvia), le pide que active una alerta. No habla con Kafka ni con los sockets: solo usa HTTP.

## Cómo funciona

Cada `INTERVALO_S` segundos (4 por defecto, como pide el enunciado de R2) hace un ciclo:

1. `GET /api/estaciones` para saber qué estaciones hay y si ya tienen alerta.
2. Pide el clima de cada ciudad **una sola vez por ciclo**, aunque haya varias estaciones en ella (así se respeta el límite de la versión gratuita de OpenWeather).
3. Para cada estación:
   - `PUT /api/estaciones/{id}/clima` con ciudad, temperatura y lluvia (solo se muestra en el panel).
   - Si hay peligro y la estación no tiene alerta: `PUT /api/estaciones/{id}/alerta`.
   - Si el peligro ha pasado y la alerta la puso WM_W (motivo que empieza por `CLIMA: `): `DELETE /api/estaciones/{id}/alerta`.

Reglas de peligro: **helada** (temperatura por debajo de `UMBRAL_HELADA`, 0 °C por defecto) y **lluvia**.

Qué hace CENTRAL con la alerta (ya implementado en CENTRAL):
- Estación libre: pasa a *Fuera de servicio* al momento.
- Estación regando: termina ese riego y después se bloquea.
- Al cancelar la alerta se reactivan solo las estaciones bloqueadas por clima, nunca las bloqueadas a mano.

Decisiones de seguridad y resiliencia:
- Las escrituras llevan la cabecera `X-API-Key`; sin clave correcta CENTRAL responde 401 y queda en la auditoría.
- Si no se consigue el clima de una ciudad, **no se activa ni se cancela nada** para sus estaciones (no se decide a ciegas).
- Si CENTRAL no responde, se registra el error y se reintenta en el siguiente ciclo.

## Cambiar las ciudades en caliente (sin reiniciar nada)

El profesor puede cambiar la ciudad de cualquier estación en cualquier momento, de dos maneras:

- **Menú de consola** (ejecutar con `docker run -it`): `WS-01 Madrid` asigna Madrid a WS-01, `todas Oslo` las cambia todas,
  `ver` muestra las ciudades y `ayuda` el menú.
- **Fichero** `ciudades.txt` (una línea `WS-01=Madrid` por estación): WM_W lo vuelve a leer cuando cambia.

En el siguiente ciclo (4 s) se recalcula el clima de esa estación y se activa o cancela la alerta.

## Archivos

| Archivo | Para qué sirve |
|---|---|
| `WM_W.java` | Programa principal. `ciclo()` hace una pasada completa, `peligro(Clima)` decide si hay alerta, `ciudadDe(id)` asigna ciudad a cada estación, `leerCiudades` interpreta `CIUDADES`. |
| `ApiCentral.java` | Cliente HTTP de la API de CENTRAL: `estaciones()`, `clima(...)`, `activarAlerta(...)`, `cancelarAlerta(...)`. |
| `ProveedorClima.java` | Interfaz del origen de datos: `consultar(ciudad)` devuelve un `Clima`. |
| `Clima.java` | Datos de una lectura: temperatura (°C) y si llueve. |
| `ClimaOpenMeteo.java` | Proveedor de reserva solo para pruebas (Open-Meteo, sin clave). |
| `ClimaOpenWeather.java` | Proveedor principal: OpenWeather *Current weather data* (`main.temp` y condición de lluvia). Se usa cuando existe `OPENWEATHER_KEY`. |
| `Json.java` | Lector mínimo de JSON (separa objetos de un array y los convierte en clave/valor) para no añadir librerías. |
| `pom.xml`, `Dockerfile` | Compilación y contenedor (`wm-w.jar`). |

## Variables de entorno

| Variable | Significado | Por defecto |
|---|---|---|
| `CENTRAL_API_URL` | Dirección de CENTRAL (también se puede pasar como primer argumento) | `http://localhost:8080` |
| `API_KEY` | Clave de la API de CENTRAL | vacía (solo lectura) |
| `CIUDADES` | Ciudad de cada estación: `WS-01=Alicante;WS-02=Madrid` | vacía |
| `CIUDAD_DEFECTO` | Ciudad de las estaciones que no aparecen en `CIUDADES` | `Alicante` |
| `INTERVALO_S` | Segundos entre consultas | `4` |
| `UMBRAL_HELADA` | Temperatura (°C) bajo la cual hay alerta | `0` |
| `OPENWEATHER_KEY` | Clave gratuita de OpenWeather (Current weather data). Sin ella se usa Open-Meteo, solo para pruebas | no definida |
| `CIUDADES_FICHERO` | Fichero de ciudades que se vuelve a leer cuando cambia (`WS-01=Madrid`, una por línea) | `ciudades.txt` |

## Ejecutar

En local (VS Code o terminal), con CENTRAL en marcha:

```
set OPENWEATHER_KEY=<tu clave de openweathermap.org>
set CENTRAL_API_URL=https://uasd-production-c612.up.railway.app
set API_KEY=<la API_KEY de CENTRAL>
java -cp target/classes WM_W
```

Una sola pasada, para probar: `java -cp target/classes WM_W --una-vez`.

Con Docker:

```
docker build -t wm-w .
docker run --rm -it -e OPENWEATHER_KEY=<clave> -e CENTRAL_API_URL=https://uasd-production-c612.up.railway.app -e API_KEY=<clave> wm-w
```

## Cómo probarlo sin esperar a una helada

Pon `UMBRAL_HELADA=40` y ejecuta una pasada: todas las estaciones tendrán "helada" y recibirán la alerta. Después
vuelve a `0` y ejecuta otra pasada: WM_W cancela las alertas que creó.
