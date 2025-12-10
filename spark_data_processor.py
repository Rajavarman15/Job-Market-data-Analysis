"""
Spark data processing job that will show up in the Spark Web UI
This script loads CSV files and performs Spark operations to demonstrate the UI
"""
import os
import time
from pyspark import SparkContext, SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, max as spark_max, min as spark_min, lit

def get_env_or_default(name, default):
    val = os.environ.get(name)
    return val if val and val.strip() != "" else default

if __name__ == '__main__':
    # Setup Python environment for workers
    py = get_env_or_default('PYSPARK_PYTHON', r"C:\Users\varma\AppData\Local\Programs\Python\Python311\python.exe")
    py_driver = get_env_or_default('PYSPARK_DRIVER_PYTHON', py)
    os.environ['PYSPARK_PYTHON'] = py
    os.environ['PYSPARK_DRIVER_PYTHON'] = py_driver

    # Spark configuration - reuse the running context's UI port
    ui_port = int(get_env_or_default('SPARK_UI_PORT', '4040'))
    bind_addr = get_env_or_default('SPARK_DRIVER_BIND_ADDRESS', '127.0.0.1')
    driver_host = get_env_or_default('SPARK_DRIVER_HOST', bind_addr)

    conf = SparkConf() \
        .setMaster("local[*]") \
        .setAppName("JobMarketAnalysis") \
        .set("spark.ui.port", "4043") \
        .set("spark.driver.bindAddress", bind_addr) \
        .set("spark.driver.host", driver_host) \
        .set("spark.sql.shuffle.partitions", "4")

    try:
        spark = SparkSession.builder.config(conf=conf).getOrCreate()
        sc = spark.sparkContext
        
        print("=" * 80)
        print(f"Spark Session Created - UI: http://{driver_host}:{ui_port}")
        print("=" * 80)
        print()

        # Load and process job market data
        data_dir = 'final_datasets/final_datasets'
        
        if not os.path.exists(data_dir):
            print(f"ERROR: Data directory '{data_dir}' not found!")
            exit(1)

        csv_files = [f for f in os.listdir(data_dir) if f.endswith('_final.csv')]
        print(f"Found {len(csv_files)} job role datasets")
        print()

        # Process first 3 files as a demo (to show jobs in UI)
        all_data = []
        for i, csv_file in enumerate(csv_files[:3]):
            file_path = os.path.join(data_dir, csv_file)
            role_name = csv_file.replace('_final.csv', '').replace('_', ' ').title()
            
            print(f"[{i+1}/3] Processing: {role_name}")
            
            # Read CSV into Spark DataFrame
            try:
                df = spark.read.option("header", "true").option("inferSchema", "true").csv(file_path)
                
                # Add role column
                df = df.withColumn("Role", col("Job_Title") if "Job_Title" in df.columns else lit(role_name))
                
                # Show record count (this creates a job in Spark UI)
                count_val = df.count()
                print(f"   → Loaded {count_val} records")
                
                # Calculate statistics (creates more Spark jobs visible in UI)
                try:
                    avg_min_sal = df.select(avg(col("Min_sal"))).collect()[0][0]
                    avg_max_sal = df.select(avg(col("Max_sal"))).collect()[0][0]
                    print(f"   → Avg Salary Range: ₹{avg_min_sal:,.0f} - ₹{avg_max_sal:,.0f}")
                except Exception as e:
                    print(f"   → Salary stats unavailable: {str(e)[:50]}")
                
                all_data.append(df)
                time.sleep(0.5)  # Brief pause to see jobs in UI
                
            except Exception as e:
                print(f"   ✗ Error processing {csv_file}: {str(e)[:80]}")

        print()
        print("=" * 80)
        print("DATA PROCESSING JOBS SUBMITTED TO SPARK")
        print("=" * 80)
        print(f"Total jobs: {len(all_data)} files processed")
        print()
        print("View the Spark Web UI to see:")
        print(f"  • Job execution timeline")
        print(f"  • Stage details and task distribution")
        print(f"  • Executor performance metrics")
        print()
        print(f"Spark Web UI: http://{driver_host}:{ui_port}")
        print()
        print("Keeping Spark session alive for 5 minutes...")
        print("Press Ctrl+C to stop")
        print()
        
        # Keep the session alive so UI remains accessible
        start_time = time.time()
        while time.time() - start_time < 300:  # 5 minutes
            time.sleep(1)

    except Exception as e:
        print(f"ERROR: {e}")
        import traceback
        traceback.print_exc()
    finally:
        try:
            spark.stop()
            print("\nSpark session stopped")
        except:
            pass
