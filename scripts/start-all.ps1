# Start order worker in a new window
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\..'; .\.venv\Scripts\python -m app.workers.order_worker"

# Start shipping worker in a new window
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\..'; .\.venv\Scripts\python -m app.workers.shipping_worker"

# Start API in a new window
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\..'; .\.venv\Scripts\uvicorn app.api.main:app --reload"

Write-Host "Started order worker, shipping worker, and API in separate windows."
