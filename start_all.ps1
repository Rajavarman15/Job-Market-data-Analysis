$workDir = "C:\project\Job_Market_Analysis_using_PySpark-main"
$python = "C:\Users\varma\AppData\Local\Programs\Python\Python311\python.exe"

# Ensure the Python variables are set for PySpark workers
$env:PYSPARK_PYTHON = $python
$env:PYSPARK_DRIVER_PYTHON = $python

Write-Host "Starting Flask app with integrated Spark support..."
Start-Process -FilePath $python -ArgumentList "`"$workDir\app.py`"" -WorkingDirectory $workDir -WindowStyle Minimized -PassThru | Out-Null

Start-Sleep -Seconds 5

Write-Host "Flask app started with Spark UI integration."
Write-Host "Dashboard: http://127.0.0.1:5000"
Write-Host "Spark UI: http://127.0.0.1:4040"