$ErrorActionPreference = "Continue"

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "   DATITOS NAM PORTFOLIO - SMOKE CHECK" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan

$allPass = $true

# Load .env for credentials & bucket defaults if exists
$MINIO_USER = "minioadmin"
$MINIO_PASS = "minioadmin"
$PUBLIC_BUCKET = "pf-public"
$DIFF_BUCKET = "pf-diff"
$DOCKER_NETWORK = "proyecto_auditoria_data_network"
$MINIO_HOST = "http://minio:9000"
if (Test-Path ".env") {
    $envContent = Get-Content ".env" -Encoding UTF8
    foreach ($line in $envContent) {
        if ($line -match "^MINIO_ROOT_USER=(.*)") { $MINIO_USER = $Matches[1].Trim() }
        if ($line -match "^MINIO_ROOT_PASSWORD=(.*)") { $MINIO_PASS = $Matches[1].Trim() }
        if ($line -match "^PF_BUCKET_PUBLIC=(.*)") { $PUBLIC_BUCKET = $Matches[1].Trim() }
        if ($line -match "^PF_BUCKET_DIFF=(.*)") { $DIFF_BUCKET = $Matches[1].Trim() }
    }
}

function Test-Check {
    param([string]$Name, [scriptblock]$Action)
    Write-Host -NoNewline "Checking $Name... "
    try {
        $result = Invoke-Command -ScriptBlock $Action
        # $result might be an array of lines, check if it contains expected success indicators
        if ($result -eq $true -or ($result -ne $false -and $?)) {
            Write-Host "PASS" -ForegroundColor Green
        } else {
            Write-Host "FAIL" -ForegroundColor Red
            $script:allPass = $false
        }
    } catch {
        Write-Host "FAIL ($($_.Exception.Message))" -ForegroundColor Red
        $script:allPass = $false
    }
}

# 1. Contenedores definidos en docker-compose.yml
Test-Check "Container pf_streamlit" { (docker ps -f name=pf_streamlit -q).Length -gt 0 }
Test-Check "Container pf_telegram_bot" { (docker ps -f name=pf_telegram_bot -q).Length -gt 0 }

# 2. MinIO Buckets (en red compartida proyecto_auditoria_data_network)
Test-Check "MinIO Buckets Exist ($PUBLIC_BUCKET, $DIFF_BUCKET)" {
    $cmd = "mc alias set pf $MINIO_HOST $MINIO_USER $MINIO_PASS > /dev/null && mc ls pf/"
    $buckets = docker run --rm --network $DOCKER_NETWORK --entrypoint /bin/sh minio/mc:latest -c "$cmd"
    ($buckets -match $PUBLIC_BUCKET) -and ($buckets -match $DIFF_BUCKET)
}

# 3. Published Data
Test-Check "At least one published bank exists ($PUBLIC_BUCKET/latest/)" {
    $cmd = "mc alias set pf $MINIO_HOST $MINIO_USER $MINIO_PASS > /dev/null && mc ls pf/$PUBLIC_BUCKET/latest/"
    $latest = docker run --rm --network $DOCKER_NETWORK --entrypoint /bin/sh minio/mc:latest -c "$cmd"
    return ($latest.Length -gt 0)
}

# 4. Dashboard Accessibility (docker-compose.yml maps 127.0.0.1:8505:8501)
Test-Check "Streamlit App Responding on :8505" {
    try {
        $response = Invoke-WebRequest -Uri "http://localhost:8505" -UseBasicParsing -TimeoutSec 5
        return ($response.StatusCode -eq 200)
    } catch {
        return $false
    }
}

Write-Host "------------------------------------------"
if ($allPass) {
    Write-Host "SMOKE CHECK RESULT: ALL PASS" -ForegroundColor Green
    Write-Host "==========================================" -ForegroundColor Cyan
    exit 0
} else {
    Write-Host "SMOKE CHECK RESULT: SOME CHECKS FAILED!" -ForegroundColor Red
    Write-Host "==========================================" -ForegroundColor Cyan
    exit 1
}
