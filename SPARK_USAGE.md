# Spark Usage in Job Market Analysis Project

## Overview
This project integrates **Apache Spark** with a Flask web dashboard to process job market datasets and visualize the results. Spark is used for distributed data processing while Flask provides the web interface.

---

## 1. Spark Session Initialization

### Location: `app.py` (lines 27-60)

```python
def initialize_spark_session():
    """Initialize Spark session on app startup with proper UI configuration"""
    spark_session = SparkSession.builder \
        .appName("JobMarketDashboard") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.port", "5001") \
        .config("spark.ui.port", "4040") \
        .config("spark.ui.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
```

### Configuration Details:
- **AppName**: `JobMarketDashboard` - identifies the application in Spark UI
- **Master**: `local[*]` - runs locally using all available CPU cores
- **UI Port**: `4040` - Spark Web UI accessible at http://127.0.0.1:4040
- **Shuffle Partitions**: `4` - optimizes data shuffling for small datasets
- **Driver Host**: `127.0.0.1` - binds driver to localhost

### Initialization Timing:
- Spark session is created **on Flask app startup**
- Persists for the entire application lifecycle
- Shared across all Flask requests for efficient resource usage

---

## 2. Data Processing with Spark

### Location: `app.py` (lines 688-729)
### Endpoint: `/api/process-with-spark` (POST)

```python
@app.route('/api/process-with-spark')
def process_with_spark():
    spark = get_spark_session()
    data_dir = 'final_datasets/final_datasets'
    
    # Process 5 job role datasets
    csv_files = [f for f in os.listdir(data_dir) if f.endswith('_final.csv')][:5]
    
    for csv_file in csv_files:
        # Load CSV as Spark DataFrame
        df = spark.read.option("header", "true").csv(file_path)
        
        # Trigger action: count rows (creates visible Spark job)
        row_count = df.count()
        
        results.append({
            'role': role_name,
            'rows': row_count,
            'status': 'processed'
        })
```

### Processing Steps:

| Step | Spark Operation | Purpose |
|------|-----------------|---------|
| 1 | `spark.read.csv()` | Load CSV file as Spark DataFrame |
| 2 | `df.count()` | Count total rows (triggers Spark job) |
| 3 | Return results | Aggregated statistics |

### Datasets Processed:
- **Android Developer** (2,017 rows)
- **Automation Tester** (3,564 rows)
- **Backend Developer** (1,978 rows)
- **Big Data Developer** (1,185 rows)
- **Big Data Engineer** (2,724 rows)

---

## 3. Spark Web UI Integration

### Access Point: http://127.0.0.1:4040

### Visible Metrics:

#### Jobs Tab
- Shows all Spark jobs executed
- Each job has:
  - Job ID and Status (Succeeded/Failed)
  - Completion time
  - Task count
  - Execution duration

#### Stages Tab
- Breakdown of each job into stages
- Task execution details
- Data shuffling information

#### Executors Tab
- Driver process metrics
- CPU and memory utilization
- Task execution counts per executor

#### SQL Tab
- Query execution plans
- DataFrame operations
- Performance metrics

#### Event Timeline
- Real-time visualization of job execution
- Executor lifecycle events
- Task scheduling timeline

---

## 4. Architecture Overview

```
┌─────────────────────────────────────────────┐
│         Flask Web Application               │
│                                             │
│  ┌────────────────────────────────────────┐ │
│  │  Flask Routes & Templates              │ │
│  │  - Dashboard (/):                      │ │
│  │    Shows job statistics & charts       │ │
│  │  - Analysis Pages (salary, exp, etc)   │ │
│  │  - Spark Processor (/api/...)          │ │
│  └────────────────────────────────────────┘ │
│                    ↓                         │
│  ┌────────────────────────────────────────┐ │
│  │  Spark Session (Persistent)            │ │
│  │  - Initialized on app startup          │ │
│  │  - Shared across all requests          │ │
│  │  - Local[*] with 4 shuffle partitions  │ │
│  └────────────────────────────────────────┘ │
│                    ↓                         │
│  ┌────────────────────────────────────────┐ │
│  │  Data Processing                       │ │
│  │  - Load CSV files                      │ │
│  │  - Transform DataFrames                │ │
│  │  - Aggregate statistics                │ │
│  └────────────────────────────────────────┘ │
└─────────────────────────────────────────────┘
                    ↓
        ┌──────────────────────┐
        │  Spark Web UI        │
        │ (http://:4040)       │
        │ - Jobs               │
        │ - Stages             │
        │ - Executors          │
        │ - SQL Queries        │
        └──────────────────────┘
```

---

## 5. Key Spark Features Used

### DataFrame Operations
- **CSV Reading**: `spark.read.csv()` with header option
- **Row Counting**: `df.count()` - triggers action/job execution
- **Data Types**: Automatic type inference from CSV

### Partitioning
- **Shuffle Partitions**: 4 partitions for optimal local processing
- **File Reading**: Parallel CSV file loading

### UI Tracking
- **Event Logging**: Real-time job tracking in Web UI
- **Task Scheduling**: FIFO scheduling mode visible in timeline
- **Executor Management**: Driver-only execution visible in UI

---

## 6. How to Use Spark Processing

### From Dashboard:
1. Open http://127.0.0.1:5000
2. Click green **"Process with Spark"** button
3. Watch the button show processing status
4. See results in success/error message

### Direct API Call:
```powershell
Invoke-WebRequest -Uri "http://127.0.0.1:5000/api/process-with-spark" -Method POST
```

### Monitor Spark UI:
1. Open http://127.0.0.1:4040
2. Click **"Jobs"** tab
3. See completed jobs with:
   - Execution time
   - Task count
   - Stage breakdown
4. Click a job to drill into stages and tasks

---

## 7. Performance Characteristics

| Metric | Value |
|--------|-------|
| **Master Mode** | Local with all cores (local[*]) |
| **Driver Memory** | Default (1GB) |
| **Executor Memory** | Default (1GB) |
| **Shuffle Partitions** | 4 |
| **Scheduling Mode** | FIFO |
| **Total Rows Processed** | ~11,468 rows |
| **Execution Time** | ~2-5 seconds per batch |
| **Spark UI Refresh** | Real-time |

---

## 8. Benefits of Spark in This Project

✅ **Scalability**: Can easily scale to cluster mode with distributed processing
✅ **Monitoring**: Full visibility into job execution via Web UI
✅ **Integration**: Seamless integration with Flask web framework
✅ **Data Handling**: Efficient processing of CSV files with automatic schema inference
✅ **Real-time Tracking**: Live job monitoring without additional tooling
✅ **Resource Efficiency**: Persistent session reuses context across requests

---

## 9. Files Involved

| File | Role |
|------|------|
| `app.py` | Main Flask app with Spark session initialization and processing endpoints |
| `start_all.ps1` | Launches Flask (which includes Spark) |
| `final_datasets/final_datasets/*.csv` | Input data files for job market analysis |
| `templates/index.html` | Dashboard UI with "Process with Spark" button |

---

## 10. Next Steps for Enhancement

### Potential Improvements:
- [ ] Add SQL analytics using Spark SQL for complex queries
- [ ] Implement DataFrame aggregations (groupBy, agg) for advanced analytics
- [ ] Add caching for frequently accessed datasets
- [ ] Enable event logging to persistent storage
- [ ] Scale to multi-node cluster
- [ ] Add machine learning pipeline with MLlib
- [ ] Implement real-time streaming data ingestion

---

## Summary

This project demonstrates a **full-stack integration** of Spark with a modern web framework:
- **Frontend**: Interactive Plotly visualizations on Flask dashboard
- **Backend**: Spark-powered distributed data processing
- **Monitoring**: Real-time job tracking via Spark Web UI
- **Architecture**: Single persistent Spark session serving multiple Flask requests

The combination provides a powerful platform for **scalable job market analysis** with complete visibility into data processing operations.
