# Set Python Path
$env:PYTHONPATH = "."

Write-Host "Running Unit & Integration Tests..." -ForegroundColor Cyan
pytest --cov=src tests/ -v
