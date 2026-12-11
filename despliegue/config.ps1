# Configuracion comun a todos los scripts. Si Railway cambia host o puerto, se cambia AQUI y en ningun otro sitio.
$KAFKA_BROKER = "tramway.proxy.rlwy.net:45381"
$CENTRAL_HOST = "switchyard.proxy.rlwy.net"
$CENTRAL_PORT = 20512
# Carga la configuración local de Registry desde .env si existe.
# Los tokens no se guardan en este script ni se suben a Git.
$raizProyecto = Split-Path $PSScriptRoot -Parent
$archivoEntorno = Join-Path $raizProyecto '.env'
if (Test-Path $archivoEntorno) {
    foreach ($linea in Get-Content $archivoEntorno) {
        if (-not [string]::IsNullOrWhiteSpace($linea) -and -not $linea.Trim().StartsWith('#')) {
            $separador = $linea.IndexOf('=')
            if ($separador -gt 0) {
                $nombre = $linea.Substring(0, $separador).Trim()
                $valor = $linea.Substring($separador + 1).Trim()
                [Environment]::SetEnvironmentVariable($nombre, $valor, 'Process')
            }
        }
    }
}

$RED    = "redws"     # red Docker donde viven Monitor y Engine de las estaciones
$IMG_WS = "wm-ws"
$IMG_FO = "wm-fo"
$IMG_W = "wm-w"

# Ubicaciones que se asignan a WS-01, WS-02, ... (sin tildes a proposito)
$UBICACIONES = @("Parque Central", "Jardines del Rio", "Plaza Norte", "Parque Sur",
                 "Rotonda Este", "Jardin Botanico", "Parque de la Paz", "Plaza Mayor")
