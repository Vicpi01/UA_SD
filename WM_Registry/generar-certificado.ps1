param(
    [Parameter(Mandatory = $true)]
    [string]$Password
)

$ErrorActionPreference = 'Stop'

$script:keytool = Get-Command keytool -ErrorAction SilentlyContinue
$script:docker = Get-Command docker -ErrorAction SilentlyContinue
$script:usarDocker = -not $script:keytool

if ($script:usarDocker -and -not $script:docker) {
    throw 'Necesitas keytool (JDK 17) o Docker Desktop para crear el certificado.'
}

$projectRoot = Split-Path -Parent $PSScriptRoot
$secretsDir = Join-Path $projectRoot 'secrets'
New-Item -ItemType Directory -Force -Path $secretsDir | Out-Null

$keyStore = Join-Path $secretsDir 'registry-keystore.p12'
$trustStore = Join-Path $secretsDir 'registry-truststore.p12'
$certificate = Join-Path $secretsDir 'registry-cert.cer'

if ((Test-Path $keyStore) -or (Test-Path $trustStore) -or (Test-Path $certificate)) {
    throw "Ya existen certificados en $secretsDir. No los sobrescribo."
}

$keyStoreForTool = $keyStore
$trustStoreForTool = $trustStore
$certificateForTool = $certificate
$script:dockerPrefix = @()

if ($script:usarDocker) {
    $volumePath = $secretsDir.Replace('\', '/')
    $script:dockerPrefix = @(
        'run', '--rm', '--volume', "${volumePath}:/certs",
        'eclipse-temurin:17-jdk', 'keytool'
    )
    $keyStoreForTool = '/certs/registry-keystore.p12'
    $trustStoreForTool = '/certs/registry-truststore.p12'
    $certificateForTool = '/certs/registry-cert.cer'
    Write-Host 'No hay keytool local; usaré Docker para generar los certificados.'
}

function Invoke-Keytool {
    param([string[]]$Argumentos)

    if ($script:usarDocker) {
        $argumentosDocker = @($script:dockerPrefix) + @($Argumentos)
        & $script:docker.Source @argumentosDocker
    } else {
        & $script:keytool.Source @Argumentos
    }

    if ($LASTEXITCODE -ne 0) {
        throw 'Falló keytool al generar o importar un certificado.'
    }
}

$argumentosGenerar = @(
    '-genkeypair',
    '-alias', 'registry',
    '-keyalg', 'RSA',
    '-keysize', '2048',
    '-storetype', 'PKCS12',
    '-keystore', $keyStoreForTool,
    '-storepass', $Password,
    '-keypass', $Password,
    '-dname', 'CN=registry',
    '-validity', '365',
    '-ext', 'SAN=dns:registry,dns:localhost,dns:host.docker.internal,ip:127.0.0.1'
)
Invoke-Keytool -Argumentos $argumentosGenerar

$argumentosExportar = @(
    '-exportcert',
    '-alias', 'registry',
    '-keystore', $keyStoreForTool,
    '-storepass', $Password,
    '-rfc',
    '-file', $certificateForTool
)
Invoke-Keytool -Argumentos $argumentosExportar

$argumentosImportar = @(
    '-importcert',
    '-alias', 'registry',
    '-file', $certificateForTool,
    '-storetype', 'PKCS12',
    '-keystore', $trustStoreForTool,
    '-storepass', $Password,
    '-noprompt'
)
Invoke-Keytool -Argumentos $argumentosImportar

Write-Host 'Certificado y truststore creados dentro de secrets/.'
Write-Host 'No subas los archivos .p12 al repositorio.'
