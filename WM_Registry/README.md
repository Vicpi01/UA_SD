# WM_Registry

Este módulo es el primer paso de la integración con las WaterStations. Recibe altas por HTTPS, crea un secreto aleatorio y lo guarda en SQLite. Más adelante el Monitor usará la primera ruta y CENTRAL consultará la segunda.

## Rutas

### Alta o recuperación de la credencial

`POST /api/stations/register`

La petición usa `Authorization: Bearer <token-de-esta-WS>` y este JSON:

```json
{"id":"WS-01","ubicacion":"Parque Central"}
```

Registry devuelve HTTP `201` en el primer alta y `200` al repetirla. En ambos casos devuelve `secreto` en Base64. Si la credencial fue revocada, devuelve HTTP `410`.

### Consulta desde CENTRAL

`GET /internal/secrets/WS-01`

La petición usa la cabecera `X-Token-Servicio`. Una estación no registrada o revocada devuelve HTTP `404`.

### Revocación administrativa

`DELETE /api/stations/WS-01`

La petición usa `Authorization: Bearer <REGISTRY_ADMIN_TOKEN>`. La revocación borra el secreto y no permite reutilizar el alta de ese ID.

## Preparar el certificado local

Desde la carpeta raíz del proyecto, primero copia el archivo de ejemplo:

```powershell
Copy-Item .env.example .env
```

Genera el certificado y el truststore. El script usa `keytool` si tienes un JDK instalado; si no, usa Docker Desktop:

```powershell
.\WM_Registry\generar-certificado.ps1 -Password "local-only-changeit"
```

## Arrancar el servicio

```powershell
docker compose --env-file .env -f docker-compose.registry.yml up --build
```

Registry escucha en `https://localhost:8443`. La base SQLite queda en el volumen Docker `registry-data`, no en la carpeta de código.

## Contrato de datos

| Dato | Uso |
|---|---|
| `REGISTRY_ENROLLMENTS` | Relaciona cada ID con su token de inscripción. |
| `REGISTRY_SERVICE_TOKEN` | Permite a CENTRAL consultar credenciales. |
| `REGISTRY_ADMIN_TOKEN` | Permite revocar una inscripción. |
| `REGISTRY_KEYSTORE_PATH` y `REGISTRY_KEYSTORE_PASSWORD` | Certificado HTTPS del servidor Registry. |
| `REGISTRY_DB` | Ruta del archivo SQLite persistente. |

Los secretos se guardan como texto Base64 en SQLite. Base64 codifica el valor, no lo cifra; la protección de este paso es HTTPS durante el transporte, control de acceso a los endpoints y el volumen privado. No se debe subir a Git el keystore ni el archivo `.env`.
