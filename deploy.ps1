[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
Set-Location -LiteralPath $PSScriptRoot

function New-HexSecret([int]$Bytes) {
    $buffer = [byte[]]::new($Bytes)
    [Security.Cryptography.RandomNumberGenerator]::Fill($buffer)
    return [Convert]::ToHexString($buffer).ToLowerInvariant()
}

function Set-EnvValue([string]$Key, [string]$Value) {
    $path = Join-Path $PSScriptRoot '.env'
    $lines = [Collections.Generic.List[string]]::new()
    $found = $false
    foreach ($line in [IO.File]::ReadAllLines($path)) {
        if ($line -match ('^' + [Regex]::Escape($Key) + '=')) {
            $lines.Add("$Key=$Value")
            $found = $true
        } else {
            $lines.Add($line)
        }
    }
    if (-not $found) { $lines.Add("$Key=$Value") }
    [IO.File]::WriteAllLines($path, $lines, [Text.UTF8Encoding]::new($false))
}

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw '未找到 Docker，请先安装 Docker Desktop。'
}
docker compose version | Out-Null
if ($LASTEXITCODE -ne 0) { throw '当前 Docker 未提供 Compose 插件。' }
docker info | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Docker 服务未运行，请先启动 Docker Desktop。' }

if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item -LiteralPath '.env.example' -Destination '.env'
    Set-EnvValue 'MYSQL_ROOT_PASSWORD' (New-HexSecret 24)
    Set-EnvValue 'GPT_MYSQL_PASSWORD' (New-HexSecret 24)
    Set-EnvValue 'GPT_REDIS_PASSWORD' (New-HexSecret 24)
    Set-EnvValue 'GPT_WEB_SESSION_SECRET' (New-HexSecret 32)
    Write-Host '已生成本机专用 .env 和随机凭据。'
}

docker compose --env-file .env config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Compose 配置校验失败。' }
docker compose --env-file .env up -d --build --remove-orphans
if ($LASTEXITCODE -ne 0) { throw '容器启动失败。' }

$webId = docker compose --env-file .env ps -q web
$status = ''
for ($attempt = 0; $attempt -lt 60; $attempt++) {
    $status = docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' $webId 2>$null
    if ($status -eq 'healthy') { break }
    if ($status -eq 'unhealthy') { throw 'Web 容器健康检查失败，请运行 docker compose logs web。' }
    Start-Sleep -Seconds 2
}
if ($status -ne 'healthy') { throw '等待 Web 服务就绪超时，请运行 docker compose ps。' }

$portLine = Get-Content -LiteralPath '.env' | Where-Object { $_ -match '^GPT_WEB_PORT=' } | Select-Object -Last 1
$port = if ($portLine) { ($portLine -split '=', 2)[1] } else { '8898' }
Write-Host "`n部署完成：http://127.0.0.1:$port"
Write-Host '查看状态：docker compose ps'
Write-Host '查看日志：docker compose logs -f'
