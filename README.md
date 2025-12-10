# Job_Market_Analysis_using_PySpark
This project aims to do Job Market Analysis on Dataset of 61000 rows which we extracted from www.naukri.com using Octoparse tool. Our Project's goal is to predict maximum and minimum salary for a particular job title based on Minimum and Maximum Experience and Job Title in the Industry. For this we preprocessed the 26 datasets(for 26 different Job Titles) using Numpy and Pandas. We then merged these 26 csv files into a single csv through a python code. We then put this file in Apache Spark where we established a Spark Session for removing outliers(using std. dev.) from our Predictor fields and then encoding those fields which have categorical entries in them through PySpark. We then applied Machine Learning models (Decision Tree Regressor and Random Forest Regressor) on our dataset. We Evaluated our model through Regression evaluation metrics(MAE,RMSE,R2 & Adjusted R2). Made dashboards to visualize the job market scenario using Tableau.

## Running the project (Flask + local Spark UI)

1. Install requirements (use Python 3.11 recommended):

```powershell
cd "C:\project\Job_Market_Analysis_using_PySpark-main"
C:\Users\varma\AppData\Local\Programs\Python\Python311\python.exe -m pip install -r requirements.txt
```

2. Start both the Flask app and a local Spark driver (which exposes the Spark UI) using the included script:

```powershell
cd "C:\project\Job_Market_Analysis_using_PySpark-main"
powershell -ExecutionPolicy Bypass -File start_all.ps1
```

3. Open the dashboard in your web browser: http://127.0.0.1:5000

4. Open the Spark Web UI: http://127.0.0.1:4040

If you need to expose the Spark UI to the network (for access from another machine), update `start_spark_ui.py` to set `SPARK_DRIVER_HOST` and `SPARK_DRIVER_BIND_ADDRESS` to your machine's LAN IP and open firewall port 4040.
