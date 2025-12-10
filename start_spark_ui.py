import os
from pyspark import SparkContext, SparkConf
import time
import os
import sys


def get_env_or_default(name, default):
    val = os.environ.get(name)
    return val if val and val.strip() != "" else default


if __name__ == '__main__':
    # Resolve Python path for worker and driver; keep a fallback to configured Python
    py = get_env_or_default('PYSPARK_PYTHON', r"C:\Users\varma\AppData\Local\Programs\Python\Python311\python.exe")
    py_driver = get_env_or_default('PYSPARK_DRIVER_PYTHON', py)
    os.environ['PYSPARK_PYTHON'] = py
    os.environ['PYSPARK_DRIVER_PYTHON'] = py_driver

    # Allow overriding bind addresses and UI port via env vars. Default to localhost:4040
    ui_port = int(get_env_or_default('SPARK_UI_PORT', '4040'))
    bind_addr = get_env_or_default('SPARK_DRIVER_BIND_ADDRESS', '127.0.0.1')
    driver_host = get_env_or_default('SPARK_DRIVER_HOST', bind_addr)

    # optional log file in repository root for easier debugging
    log_path = os.path.join(os.getcwd(), 'spark_driver.log')
    try:
        with open(log_path, 'a', encoding='utf-8') as fh:
            fh.write(f"Starting SparkContext: bind={bind_addr}, host={driver_host}, port={ui_port}\n")
    except Exception:
        # If writing to log fails, continue and print to stdout
        pass

    conf = SparkConf() \
        .setMaster("local[*]") \
        .setAppName("LocalSparkUI") \
        .set("spark.ui.port", str(ui_port)) \
        .set("spark.driver.bindAddress", bind_addr) \
        .set("spark.driver.host", driver_host)

    # Construct and start Spark context
    try:
        sc = SparkContext(conf=conf)
    except Exception as e:
        print(f"Failed to create SparkContext: {e}")
        with open(log_path, 'a', encoding='utf-8') as fh:
            fh.write(f"Failed to create SparkContext: {e}\n")
        sys.exit(1)

    # Print and log the UI URL if available
    ui_url = getattr(sc, 'uiWebUrl', None)
    if not ui_url:
        # Fallback to constructed URL
        ui_url = f"http://{driver_host}:{ui_port}"
    print(f"Spark context started. Visit {ui_url} to view the Spark UI.")
    with open(log_path, 'a', encoding='utf-8') as fh:
        fh.write(f"Spark context started. UI URL: {ui_url}\n")

    try:
        # Keep the process alive so the UI remains accessible
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        print("Stopping Spark context...")
    finally:
        sc.stop()
