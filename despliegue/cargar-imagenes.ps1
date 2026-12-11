# EJECUTAR EN CADA PC DE LA UNIVERSIDAD (una sola vez). Carga las imagenes .tar que haya en despliegue\imagenes.
# PC LAB 2 necesita wm-ws.tar; PC LAB 1 usa wm-fo.tar y wm-w.tar.
$tars = Get-ChildItem "$PSScriptRoot\imagenes\*.tar" -ErrorAction SilentlyContinue
if (-not $tars) {
    Write-Host "No hay ningun .tar en $PSScriptRoot\imagenes" -ForegroundColor Red
    Write-Host "Alternativa con internet: construye las imagenes wm-ws, wm-fo y wm-w desde sus carpetas."
    exit 1
}
foreach ($f in $tars) {
    Write-Host "Cargando $($f.Name) ..." -ForegroundColor Cyan
    docker load -i $f.FullName
}
Write-Host "`nImagenes disponibles:" -ForegroundColor Green
docker images | Select-String "REPOSITORY|wm-"
