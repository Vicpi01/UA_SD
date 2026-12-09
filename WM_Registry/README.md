
## Conectar CENTRAL con Registry

Para que CENTRAL busque las credenciales en este servicio, configura estas variables en el servicio de CENTRAL:

| Variable | Ejemplo local | Uso |
|---|---|---|
| `REGISTRY_URL` | `https://localhost:8443` | Dirección HTTPS de WM_Registry, sin añadir la ruta `/internal/secrets`. |
| `REGISTRY_SERVICE_TOKEN` | El mismo valor que tiene Registry | Autoriza a CENTRAL a consultar secretos. |
| `REGISTRY_TRUSTSTORE_PATH` | `secrets/registry-truststore.p12` | Truststore local generado por el script. Se puede omitir si el certificado es de confianza pública. |
| `REGISTRY_TRUSTSTORE_PASSWORD` | El mismo valor usado al generar el certificado | Contraseña del truststore local. Se puede omitir si no se configura ruta de truststore. |
| `AUTH_CRIPTO` | `true` | Activa la autenticación criptográfica de CENTRAL. |

En Railway, `REGISTRY_URL` debe apuntar al dominio HTTPS público de WM_Registry, y el servicio de CENTRAL debe tener el mismo `REGISTRY_SERVICE_TOKEN` que Registry. Si el certificado está firmado por una entidad pública reconocida por Java, no configures las variables del truststore.

Si `REGISTRY_URL` no está configurada, CENTRAL sigue usando el fichero o la variable `SECRETOS` de Release 1. Cuando `REGISTRY_URL` sí está configurada, los secretos se obtienen de Registry y no se usa el modo anterior como alternativa si Registry falla.