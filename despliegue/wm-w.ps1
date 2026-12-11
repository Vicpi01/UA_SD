# Arranca WM_W.
. "$PSScriptRoot\config.ps1"

foreach ($v in "OPENWEATHER_KEY", "CENTRAL_API_URL", "WMW_API_KEY") {
    if ([string]::IsNullOrWhiteSpace([Environment]::GetEnvironmentVariable($v))) {
        Write-Host "Falta $v en el archivo .env" -ForegroundColor Red
        exit 1
    }
}
$env:API_KEY = $env:WMW_API_KEY
$archivoCiudades = Join-Path $PSScriptRoot 'ciudades.txt'
$archivoCiudades = (Resolve-Path $archivoCiudades).Path.Replace('\', '/')

docker rm -f wmw 2>$null | Out-Null
docker run --rm -it --name wmw --volume "${archivoCiudades}:/app/ciudades.txt" -e OPENWEATHER_KEY -e CENTRAL_API_URL -e API_KEY $IMG_W
