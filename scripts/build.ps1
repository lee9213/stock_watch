param(
    [Parameter(Mandatory = $true)]
    [string]$Version
)

$ErrorActionPreference = "Stop"

function Invoke-CheckedCommand {
    param([string]$Command, [string[]]$Arguments)

    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Command failed with exit code ${LASTEXITCODE}: $Command $($Arguments -join ' ')"
    }
}

if (-not (Get-Command "docker" -ErrorAction SilentlyContinue)) {
    throw "需要 docker"
}

$projectRoot = Split-Path -Parent $PSScriptRoot
$imageName = "sunxiao0721/panwatch"
$fullImage = "${imageName}:$Version"

Push-Location $projectRoot
try {
    Write-Host "🚀 PanWatch 构建脚本"
    Write-Host "版本: $Version"

    Write-Host "🐳 构建 Docker 镜像 (linux/amd64)..."
    Invoke-CheckedCommand "docker" @("build", "--platform", "linux/amd64", "--build-arg", "VERSION=$Version", "-t", $fullImage, ".")

    if ($Version -ne "latest") {
        Invoke-CheckedCommand "docker" @("tag", $fullImage, "${imageName}:latest")
        Write-Host "✅ 镜像已构建: $fullImage 和 ${imageName}:latest"
    }
    else {
        Write-Host "✅ 镜像已构建: $fullImage"
    }
}
finally {
    Pop-Location
}
