# Set Python Path
$env:PYTHONPATH = "."

Write-Host "Starting performance benchmark..." -ForegroundColor Cyan
python tests/performance/benchmark.py
