param(
    [string]$BindHost = "",
    [int]$Port = 0
)

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location $PSScriptRoot

if ([string]::IsNullOrWhiteSpace($BindHost)) {
    $BindHost = if ($env:MEDIADB_HOST) { $env:MEDIADB_HOST } else { "127.0.0.1" }
}
if ($Port -le 0) {
    $Port = if ($env:MEDIADB_PORT -and ($env:MEDIADB_PORT -as [int])) { [int]$env:MEDIADB_PORT } else { 8000 }
}

$probeHost = if ($BindHost -eq "0.0.0.0" -or $BindHost -eq "::") { "127.0.0.1" } else { $BindHost }
$baseUrl = "http://${probeHost}:${Port}"

# 仅探测端口状态，绝不强行结束任何监听进程
$listeners = @(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)
# CIM 在受限环境可能无法列出监听者，仅对本机启动端口补做连接检测。
if ($listeners.Count -eq 0 -and $probeHost -in @("localhost", "127.0.0.1", "::1")) {
    $client = [System.Net.Sockets.TcpClient]::new()
    try {
        if ($client.ConnectAsync($probeHost, $Port).Wait(1000) -and $client.Connected) {
            $listeners = @([PSCustomObject]@{ OwningProcess = $null })
        }
    } catch [System.AggregateException] {
        # 端口未监听
    } finally {
        $client.Dispose()
    }
}
if ($listeners.Count -gt 0) {
    $isMediaDB = $false
    try {
        $resp = Invoke-RestMethod -Uri "${baseUrl}/health" -TimeoutSec 2 -ErrorAction Stop
        if ($resp -and $resp.service -eq "mediadb") {
            $isMediaDB = $true
        }
    } catch {
        $isMediaDB = $false
    }

    if ($isMediaDB) {
        Write-Host "MediaDB 服务已在运行中，无需重复启动。" -ForegroundColor Green
        Write-Host "  Web 管理后台 : $baseUrl" -ForegroundColor Cyan
        Write-Host "  Swagger 文档 : ${baseUrl}/docs" -ForegroundColor Cyan
        exit 0
    }

    $owners = @()
    foreach ($conn in $listeners) {
        if ($null -eq $conn.OwningProcess) { $owners += "PID 未知"; continue }
        $ownerPid = $conn.OwningProcess
        $procName = "unknown"
        try {
            $procName = (Get-Process -Id $ownerPid -ErrorAction Stop).ProcessName
        } catch {}
        $entry = "${procName}(PID=${ownerPid})"
        if ($owners -notcontains $entry) {
            $owners += $entry
        }
    }
    Write-Host "错误：端口 $Port 已被其他程序占用（$($owners -join ', ')），MediaDB 不会终止其他进程。" -ForegroundColor Red
    Write-Host "可用参数示例：" -ForegroundColor Yellow
    Write-Host "  .\start.ps1 -Port 8001" -ForegroundColor Yellow
    Write-Host "  .\start.ps1 -BindHost 127.0.0.1 -Port 8001" -ForegroundColor Yellow
    Write-Host "  或通过环境变量 MEDIADB_PORT / MEDIADB_HOST 指定监听地址与端口" -ForegroundColor Yellow
    exit 1
}

if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
}

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  MediaDB 自建全自动影视媒体资料平台 (Windows 11 本地运行版)" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  Web 管理后台 : $baseUrl"
Write-Host "  Swagger 文档 : ${baseUrl}/docs"
Write-Host "  账号与密钥   : 请查看项目根目录 .env 配置"
Write-Host "  停止服务     : 按 Ctrl + C"
Write-Host "============================================================" -ForegroundColor Cyan

$env:PYTHONPATH = Join-Path $PSScriptRoot "backend"
& ".\.venv\Scripts\python.exe" -m uvicorn app.main:app --host $BindHost --port $Port
exit $LASTEXITCODE
