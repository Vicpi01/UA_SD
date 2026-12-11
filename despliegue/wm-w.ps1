# Lanza WM_W (clima) en Docker. Lee los valores del archivo .env de la raiz del proyecto (a traves de config.ps1).
# Variables necesarias en .env:
#   OPENWEATHER_KEY=...      (tu clave de OpenWeather)
#   CENTRAL_API_URL=...      (p. ej. https://uasd-production-c612.up.railway.app)
#   WMW_API_KEY=...          (la API_KEY de CENTRAL, la que va en X-API-Key)
. "$PSScriptRoot\config.ps1"

foreach ($v in "OPENWEATHER_KEY", "CENTRAL_API_URL", "WMW_API_KEY") {
    if ([string]::IsNullOrWhiteSpace([Environment]::GetEnvironmentVariable($v))) {
        Write-Host "Falta $v en el archivo .env" -ForegroundColor Red
        exit 1
    }
}
$env:API_KEY = $env:WMW_API_KEY

docker rm -f wmw 2>$null | Out-Null
docker run --rm -it --name wmw -e OPENWEATHER_KEY -e CENTRAL_API_URL -e API_KEY wm-w