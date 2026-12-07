$ErrorActionPreference = "Stop"
$project = "linkup-accept"
$composeArgs = @("compose", "-p", $project, "-f", "compose.yaml", "--env-file", ".env.example")
$env:MVP_BASE_URL = if ($env:MVP_BASE_URL) { $env:MVP_BASE_URL } else { "http://127.0.0.1:8080" }

try {
    & docker @composeArgs down --remove-orphans -v
    if ($LASTEXITCODE -ne 0) { throw "Unable to reset the dedicated acceptance-test Compose project" }
    & docker @composeArgs up -d --build --wait --wait-timeout 180
    if ($LASTEXITCODE -ne 0) { throw "Compose stack failed to build or become ready" }
    & python scripts/accept_mvp.py
    if ($LASTEXITCODE -ne 0) { throw "MVP acceptance scenario failed" }
}
finally {
    & docker @composeArgs down --remove-orphans -v
}
