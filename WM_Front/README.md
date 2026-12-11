# WM_Front

Front publico de WaterManagement (Node.js, sin dependencias). Muestra en tiempo real, consumiendo API_Central:
estaciones (registro, activacion, token/clave, clima, alertas), operarios, riegos en curso e historial,
mensajes de WM_W, errores/avisos y auditoria.

Es de **solo lectura**: `server.js` sirve la pagina y reenvia unicamente GET a
`/api/estaciones`, `/api/operarios`, `/api/riegos`, `/api/eventos` y `/api/estado`. No expone ordenes ni la API key.

## Variables
- `CENTRAL_API_URL` (obligatoria): p. ej. `https://uasd-production-c612.up.railway.app`
- `PORT` (opcional, Railway la pone sola; por defecto 8080)

## Local
    CENTRAL_API_URL=https://uasd-production-c612.up.railway.app node server.js
    # http://localhost:8080

## Railway
Nuevo servicio desde el repo, Root Directory `WM_Front`, variable `CENTRAL_API_URL`, Generate Domain.
