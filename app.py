
from flask import Flask, render_template, jsonify, redirect
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import os
import numpy as np
from datetime import datetime
import sys

# Import PySpark for data processing
try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, avg, count, lit
    SPARK_AVAILABLE = True
except:
    SPARK_AVAILABLE = False
    print("PySpark not available")

app = Flask(__name__)

# Global Spark session for data processing
spark_session = None

def initialize_spark_session():
    """Initialize Spark session on app startup with proper UI configuration"""
    global spark_session
    if not SPARK_AVAILABLE:
        return None
    
    try:
        # Set environment variables for Python worker processes
        py_exec = r"C:\Users\varma\AppData\Local\Programs\Python\Python311\python.exe"
        os.environ['PYSPARK_PYTHON'] = py_exec
        os.environ['PYSPARK_DRIVER_PYTHON'] = py_exec
        
        print("[Spark] Initializing Spark session...")
        spark_session = SparkSession.builder \
            .appName("JobMarketDashboard") \
            .master("local[*]") \
            .config("spark.driver.host", "127.0.0.1") \
            .config("spark.driver.port", "5001") \
            .config("spark.driver.bindAddress", "127.0.0.1") \
            .config("spark.ui.port", "4040") \
            .config("spark.ui.enabled", "true") \
            .config("spark.sql.shuffle.partitions", "4") \
            .config("spark.eventLog.enabled", "false") \
            .getOrCreate()
        
        print(f"[Spark] Session created. UI: http://127.0.0.1:4040")
        return spark_session
    except Exception as e:
        print(f"[Spark] Error initializing session: {e}")
        import traceback
        traceback.print_exc()
        return None

def get_spark_session():
    """Get or create a Spark session for data processing"""
    global spark_session
    if not SPARK_AVAILABLE:
        return None
    if spark_session is None:
        spark_session = initialize_spark_session()
    return spark_session

def load_and_process_data(folder_path):
    """Load and process all dataset files using pandas"""
    datasets = {}
    for file in os.listdir(folder_path):
        if file.endswith('_final.csv'):
            role_name = file.replace('_final.csv', '').replace('_', ' ').title()
            file_path = os.path.join(folder_path, file)
            df = pd.read_csv(file_path)

            # Convert salary and experience columns to numeric
            df['Min_sal'] = pd.to_numeric(df['Min_sal'], errors='coerce')
            df['Max_sal'] = pd.to_numeric(df['Max_sal'], errors='coerce')
            df['Min_exp'] = pd.to_numeric(df['Min_exp'], errors='coerce')
            df['Max_exp'] = pd.to_numeric(df['Max_exp'], errors='coerce')

            datasets[role_name] = df
    return datasets

def create_summary_metrics(datasets):
    """Calculate summary metrics for all roles using pandas"""
    role_metrics = []
    for role, df in datasets.items():
        job_count = len(df)
        avg_min_sal = df['Min_sal'].mean()
        avg_max_sal = df['Max_sal'].mean()
        avg_exp = df['Min_exp'].mean()
        # For most common location, use value_counts
        most_common_loc = df['location'].mode().iloc[0] if not df['location'].empty else 'N/A'

        metrics = {
            'Role': role,
            'Job Count': job_count,
            'Avg Min Salary': avg_min_sal,
            'Avg Max Salary': avg_max_sal,
            'Avg Experience': avg_exp,
            'Most Common Location': most_common_loc
        }
        role_metrics.append(metrics)
    return pd.DataFrame(role_metrics)

def create_salary_plots(role_summary, combined_df):
    """Create all salary-related plots"""
    # Salary distribution by role using a simple bar chart
    role_salary = go.Figure()

    # Calculate average salaries for roles
    role_avg_salaries = role_summary[['Role', 'Avg Min Salary', 'Avg Max Salary']].copy()
    role_avg_salaries['Avg Salary'] = (role_avg_salaries['Avg Min Salary'] + role_avg_salaries['Avg Max Salary']) / 2

    # Create bar chart
    role_salary.add_trace(go.Bar(
        x=role_avg_salaries['Role'],
        y=role_avg_salaries['Avg Salary'],
        marker_color='rgb(7,40,89)',
        text=role_avg_salaries['Avg Salary'].apply(lambda x: f'₹{x:,.0f}'),
        textposition='auto'
    ))

    role_salary.update_layout(
        title='Average Salary by Role',
        yaxis_title='Average Salary (₹)',
        xaxis_title='Role',
        height=600,
        showlegend=False,
        font=dict(size=12),
        plot_bgcolor='white',
        xaxis=dict(tickangle=45)
    )

    # Salary vs Experience as a simple bar chart
    salary_exp = go.Figure()

    # Group by experience ranges and calculate average salary
    exp_bins = [0, 1, 2, 3, 5, 7, 10, 15, 20]
    exp_labels = ['0-1', '1-2', '2-3', '3-5', '5-7', '7-10', '10-15', '15-20', '20+']
    combined_df['Exp_Range'] = pd.cut(combined_df['Min_exp'], bins=exp_bins + [float('inf')], labels=exp_labels, right=False)

    exp_salary_avg = combined_df.groupby('Exp_Range')['Min_sal'].mean().reset_index()
    exp_salary_avg['Min_sal'] = exp_salary_avg['Min_sal'].fillna(0)

    # Create bar chart
    salary_exp.add_trace(go.Bar(
        x=exp_salary_avg['Exp_Range'],
        y=exp_salary_avg['Min_sal'],
        marker_color='rgb(26, 118, 255)',
        text=exp_salary_avg['Min_sal'].apply(lambda x: f'₹{x:,.0f}'),
        textposition='auto'
    ))

    salary_exp.update_layout(
        title='Average Salary by Experience Level',
        xaxis_title='Years of Experience',
        yaxis_title='Average Salary (₹)',
        height=500,
        plot_bgcolor='white',
        font=dict(size=12),
        showlegend=False
    )

    # Salary by location - Enhanced visualization
    location_stats = combined_df.groupby('location').agg({
        'Min_sal': ['mean', 'count'],
        'Max_sal': ['mean', 'count']
    }).round(2)
    location_stats.columns = ['min_sal_mean', 'min_sal_count', 'max_sal_mean', 'max_sal_count']
    location_stats = location_stats.nlargest(10, 'max_sal_mean')
    
    salary_loc = go.Figure()
    
    # Add range bars
    salary_loc.add_trace(go.Bar(
        x=location_stats.index,
        y=location_stats['max_sal_mean'],
        name='Maximum Salary',
        marker_color='rgb(55, 83, 109)',
        opacity=0.7,
        text=location_stats['max_sal_mean'].apply(lambda x: f'₹{x:,.0f}'),
        textposition='auto'
    ))
    
    salary_loc.add_trace(go.Bar(
        x=location_stats.index,
        y=location_stats['min_sal_mean'],
        name='Minimum Salary',
        marker_color='rgb(26, 118, 255)',
        opacity=0.7,
        text=location_stats['min_sal_mean'].apply(lambda x: f'₹{x:,.0f}'),
        textposition='auto'
    ))
    
    salary_loc.update_layout(
        title='Salary Ranges by Top Locations',
        xaxis_title='Location',
        yaxis_title='Salary (₹)',
        height=500,
        barmode='group',
        plot_bgcolor='white',
        font=dict(size=12),
        showlegend=True,
        xaxis=dict(tickangle=45)
    )
    
    return {
        'salary_role_plot': role_salary.to_json(),
        'salary_exp_plot': salary_exp.to_json(),
        'salary_loc_plot': salary_loc.to_json()
    }

def create_job_distribution_plots(role_summary, combined_df):
    """Create all job distribution related plots"""
    # Role distribution with improved styling
    role_dist = go.Figure(data=[go.Pie(
        labels=role_summary['Role'],
        values=role_summary['Job Count'],
        hole=0.4,
        textinfo='label+percent',
        textposition='outside',
        pull=[0.1 if i == 0 else 0 for i in range(len(role_summary))],
        marker=dict(
            line=dict(color='white', width=2)
        )
    )])
    role_dist.update_layout(
        title={
            'text': 'Job Distribution by Role',
            'y': 0.95,
            'x': 0.5,
            'xanchor': 'center',
            'yanchor': 'top'
        },
        height=600,
        showlegend=True,
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=-0.2,
            xanchor="center",
            x=0.5
        ),
        margin=dict(b=120),
        colorway=px.colors.qualitative.Set3
    )

    # Simplified company role distribution - grouped bar chart
    top_companies_df = combined_df['company_name'].value_counts().head(10)
    company_role_data = []

    for company in top_companies_df.index:
        company_data = combined_df[combined_df['company_name'] == company]['Role'].value_counts()
        for role in company_data.index:
            company_role_data.append({
                'Company': company,
                'Role': role,
                'Count': company_data[role]
            })

    company_role_df = pd.DataFrame(company_role_data)
    company_role_plot = go.Figure()

    # Create grouped bar chart instead of stacked
    for role in combined_df['Role'].unique():
        role_data = company_role_df[company_role_df['Role'] == role]
        if not role_data.empty:
            company_role_plot.add_trace(go.Bar(
                name=role,
                x=role_data['Company'],
                y=role_data['Count'],
                text=role_data['Count'],
                textposition='auto',
            ))

    company_role_plot.update_layout(
        title={
            'text': 'Job Distribution by Top Companies and Roles',
            'y': 0.95,
            'x': 0.5,
            'xanchor': 'center',
            'yanchor': 'top'
        },
        xaxis_title='Company',
        yaxis_title='Number of Jobs',
        height=600,
        barmode='group',  # Changed from 'stack' to 'group'
        showlegend=True,
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=-0.3,
            xanchor="center",
            x=0.5
        ),
        xaxis=dict(tickangle=45),
        margin=dict(b=100)  # Add bottom margin for rotated labels
    )

    return {
        'role_dist_plot': role_dist.to_json(),
        'company_role_plot': company_role_plot.to_json()
    }

def create_experience_plots(role_summary, combined_df):
    """Create all experience-related plots"""
    # Experience distribution as a pie chart
    exp_dist = go.Figure()

    # Calculate average experience
    combined_df['Avg_Exp'] = (combined_df['Min_exp'] + combined_df['Max_exp']) / 2

    # Group by experience ranges and count
    exp_bins = [0, 1, 2, 3, 5, 7, 10, 15, 20]
    exp_labels = ['0-1', '1-2', '2-3', '3-5', '5-7', '7-10', '10-15', '15-20', '20+']
    combined_df['Exp_Range'] = pd.cut(combined_df['Avg_Exp'], bins=exp_bins + [float('inf')], labels=exp_labels, right=False)

    exp_range_counts = combined_df['Exp_Range'].value_counts().sort_index()

    # Create pie chart
    exp_dist.add_trace(go.Pie(
        labels=exp_range_counts.index,
        values=exp_range_counts.values,
        hole=0.4,
        textinfo='label+percent',
        textposition='outside',
        marker=dict(
            colors=px.colors.qualitative.Set3,
            line=dict(color='white', width=2)
        ),
        hovertemplate="Experience Range: %{label}<br>" +
                      "Jobs: %{value}<br>" +
                      "Percentage: %{percent}<br>" +
                      "<extra></extra>"
    ))

    exp_dist.update_layout(
        title={
            'text': 'Experience Requirements Distribution',
            'y': 0.95,
            'x': 0.5,
            'xanchor': 'center',
            'yanchor': 'top'
        },
        height=500,
        showlegend=True,
        legend=dict(
            orientation="v",
            yanchor="bottom",
            y=0.1,
            xanchor="right",
            x=1.1
        )
    )

    # Experience by role as a bar chart
    exp_role = go.Figure()

    # Calculate average experience by role
    role_exp_avg = combined_df.groupby('Role')['Avg_Exp'].mean().reset_index()
    role_exp_avg = role_exp_avg.sort_values('Avg_Exp', ascending=False)

    # Create bar chart
    exp_role.add_trace(go.Bar(
        x=role_exp_avg['Role'],
        y=role_exp_avg['Avg_Exp'],
        marker_color='rgb(26, 118, 255)',
        text=role_exp_avg['Avg_Exp'].apply(lambda x: f'{x:.1f}'),
        textposition='auto'
    ))

    exp_role.update_layout(
        title={
            'text': 'Average Experience by Role',
            'y': 0.95,
            'x': 0.5,
            'xanchor': 'center',
            'yanchor': 'top'
        },
        xaxis_title='Role',
        yaxis_title='Average Years of Experience',
        height=600,
        showlegend=False,
        plot_bgcolor='white',
        xaxis=dict(tickangle=45)
    )

    # Entry level jobs with improved visualization
    entry_level = combined_df[combined_df['Min_exp'] <= 2]
    entry_level_dist = entry_level['Role'].value_counts()
    
    # Calculate percentages
    entry_level_pct = (entry_level['Role'].value_counts() / len(entry_level) * 100).round(1)
    
    entry_plot = go.Figure()
    entry_plot.add_trace(go.Bar(
        x=entry_level_dist.index,
        y=entry_level_dist.values,
        marker_color='rgb(26, 118, 255)',
        text=entry_level_dist.values,
        textposition='auto'
    ))
    entry_plot.update_layout(
        title={
            'text': 'Jobs for Freshers (0-2 Years Experience)',
            'y': 0.95,
            'x': 0.5,
            'xanchor': 'center',
            'yanchor': 'top'
        },
        xaxis_title='Role',
        yaxis_title='Number of Jobs',
        height=450,
        showlegend=False,
        plot_bgcolor='white',
        xaxis=dict(tickangle=45),
        annotations=[dict(
            text=f'Total: {len(entry_level)} jobs',
            x=0.5,
            y=-0.1,
            showarrow=False,
            font=dict(size=12)
        )]
    )

    # Senior level jobs with improved visualization
    senior_level = combined_df[combined_df['Min_exp'] >= 5]
    senior_level_dist = senior_level['Role'].value_counts()
    
    # Calculate percentages
    senior_level_pct = (senior_level['Role'].value_counts() / len(senior_level) * 100).round(1)
    
    senior_plot = go.Figure()
    senior_plot.add_trace(go.Bar(
        x=senior_level_dist.index,
        y=senior_level_dist.values,
        marker_color='rgb(26, 118, 255)',
        text=senior_level_dist.values,
        textposition='auto'
    ))
    senior_plot.update_layout(
        title={
            'text': 'Jobs for Experienced Professionals (5+ Years)',
            'y': 0.95,
            'x': 0.5,
            'xanchor': 'center',
            'yanchor': 'top'
        },
        xaxis_title='Role',
        yaxis_title='Number of Jobs',
        height=450,
        showlegend=False,
        plot_bgcolor='white',
        xaxis=dict(tickangle=45),
        annotations=[dict(
            text=f'Total: {len(senior_level)} jobs',
            x=0.5,
            y=-0.1,
            showarrow=False,
            font=dict(size=12)
        )]
    )

    return {
        'exp_dist_plot': exp_dist.to_json(),
        'exp_role_plot': exp_role.to_json(),
        'entry_level_plot': entry_plot.to_json(),
        'senior_level_plot': senior_plot.to_json()
    }

def create_location_plot(combined_df):
    """Create location distribution plot"""
    location_counts = combined_df['location'].value_counts().head(10)
    fig = go.Figure(data=[go.Pie(
        labels=location_counts.index,
        values=location_counts.values,
        hole=0.4,
        textinfo='label+percent',
        textposition='outside',
        marker=dict(
            colors=px.colors.qualitative.Set3,
            line=dict(color='white', width=2)
        ),
        hovertemplate="Location: %{label}<br>" +
                      "Jobs: %{value}<br>" +
                      "Percentage: %{percent}<br>" +
                      "<extra></extra>"
    )])
    fig.update_layout(
        title={
            'text': 'Top 10 Locations for Tech Jobs',
            'y': 0.95,
            'x': 0.5,
            'xanchor': 'center',
            'yanchor': 'top'
        },
        height=600,
        showlegend=True,
        legend=dict(
            orientation="v",
            yanchor="bottom",
            y=0.1,
            xanchor="right",
            x=1.1
        )
    )
    return fig.to_json()

# Load data at startup
datasets = load_and_process_data('final_datasets/final_datasets')
combined_df = pd.concat([df.assign(Role=role) for role, df in datasets.items()], ignore_index=True)
role_summary = create_summary_metrics(datasets)

@app.route('/')
def index():
    # Summary statistics
    total_jobs = len(combined_df)
    unique_companies = combined_df['company_name'].nunique()
    job_roles_count = len(datasets)
    avg_salary_min = combined_df['Min_sal'].mean()
    avg_salary_max = combined_df['Max_sal'].mean()
    avg_experience = combined_df['Min_exp'].mean()

    # Create plots
    salary_dist = go.Figure()
    salary_dist.add_trace(go.Histogram(
        x=[(min_sal + max_sal)/2 for min_sal, max_sal in zip(combined_df['Min_sal'], combined_df['Max_sal'])],
        name='Average Salary',
        marker_color='blue',
        opacity=0.7
    ))
    salary_dist.update_layout(
        title='Salary Distribution',
        xaxis_title='Salary (₹)',
        yaxis_title='Number of Jobs',
        height=400
    )

    job_roles = go.Figure(data=[go.Pie(
        labels=role_summary['Role'],
        values=role_summary['Job Count'],
        hole=0.4
    )])
    job_roles.update_layout(
        title='Job Roles Distribution',
        height=400
    )

    exp_plot = go.Figure()
    for role in combined_df['Role'].unique():
        role_data = combined_df[combined_df['Role'] == role]
        exp_plot.add_trace(go.Box(
            y=role_data['Min_exp'],
            name=role,
            boxpoints=False
        ))
    exp_plot.update_layout(
        title='Experience Requirements by Role',
        yaxis_title='Years of Experience',
        height=400,
        showlegend=False
    )

    # Get top locations and roles
    top_locations = combined_df['location'].value_counts().head(5).to_dict()
    top_roles = role_summary.nlargest(5, 'Job Count')[['Role', 'Job Count']].to_dict('records')

    return render_template('index.html',
                         total_jobs=total_jobs,
                         unique_companies=unique_companies,
                         job_roles_count=job_roles_count,
                         avg_salary_min=avg_salary_min,
                         avg_salary_max=avg_salary_max,
                         avg_experience=avg_experience,
                         salary_plot_json=salary_dist.to_json(),
                         job_roles_plot_json=job_roles.to_json(),
                         experience_plot_json=exp_plot.to_json(),
                         top_locations=top_locations,
                         top_roles=top_roles)

@app.route('/salary-analysis')
def salary_analysis():
    plots = create_salary_plots(role_summary, combined_df)
    
    # Calculate salary statistics
    avg_salary = (combined_df['Min_sal'].mean() + combined_df['Max_sal'].mean()) / 2
    median_salary = (combined_df['Min_sal'].median() + combined_df['Max_sal'].median()) / 2
    min_salary = combined_df['Min_sal'].min()
    max_salary = combined_df['Max_sal'].max()
    
    # Calculate average salary by role using role_summary data
    role_avg_salaries = pd.DataFrame({
        'Role': role_summary['Role'],
        'Avg_Salary': role_summary.apply(lambda x: (x['Avg Min Salary'] + x['Avg Max Salary']) / 2, axis=1)
    })
    
    # Get top paying roles
    top_paying_roles = role_avg_salaries.nlargest(5, 'Avg_Salary').set_index('Role')['Avg_Salary'].to_dict()
    
    return render_template('salary_analysis.html',
                         avg_salary=avg_salary,
                         median_salary=median_salary,
                         min_salary=min_salary,
                         max_salary=max_salary,
                         top_paying_roles=top_paying_roles,
                         salary_role_plot_json=plots['salary_role_plot'],
                         salary_exp_plot_json=plots['salary_exp_plot'],
                         salary_loc_plot_json=plots['salary_loc_plot'])

@app.route('/job-distribution')
def job_distribution():
    plots = create_job_distribution_plots(role_summary, combined_df)
    
    # Get company statistics
    company_stats = combined_df['company_name'].value_counts().head(10).to_dict()
    
    # Get company job counts by role
    company_role_stats = pd.crosstab(
        combined_df['company_name'], 
        combined_df['Role']
    ).nlargest(10, columns=combined_df['Role'].value_counts().index[0]).to_dict()
    
    return render_template('job_distribution.html',
                         role_plot_json=plots['role_dist_plot'],
                         company_role_plot_json=plots['company_role_plot'],
                         company_stats=company_stats,
                         company_role_stats=company_role_stats)

@app.route('/experience-analysis')
def experience_analysis():
    plots = create_experience_plots(role_summary, combined_df)

    # Calculate experience statistics
    avg_experience = combined_df['Min_exp'].mean()
    median_experience = combined_df['Min_exp'].median()
    entry_level_jobs = len(combined_df[combined_df['Min_exp'] <= 2])
    senior_level_jobs = len(combined_df[combined_df['Min_exp'] >= 5])

    # Calculate experience stats by role
    role_exp_stats = combined_df.groupby('Role').agg({
        'Min_exp': ['mean', 'min', 'max']
    }).round(1)
    role_exp_stats.columns = ['mean', 'min', 'max']
    exp_stats = role_exp_stats.reset_index().to_dict('records')

    return render_template('experience_analysis.html',
                         avg_experience=avg_experience,
                         median_experience=median_experience,
                         entry_level_jobs=entry_level_jobs,
                         senior_level_jobs=senior_level_jobs,
                         exp_stats=exp_stats,
                         exp_dist_plot_json=plots['exp_dist_plot'],
                         exp_role_plot_json=plots['exp_role_plot'],
                         entry_level_plot_json=plots['entry_level_plot'],
                         senior_level_plot_json=plots['senior_level_plot'])

@app.route('/location-analysis')
def location_analysis():
    # Create location distribution plot using pie chart
    plot_json = create_location_plot(combined_df)

    # Location statistics
    location_counts = combined_df['location'].value_counts()
    location_stats = location_counts.head(10).to_dict()

    return render_template('location_analysis.html',
                         plot_json=plot_json,
                         location_stats=location_stats)

@app.route('/api/role-details/<role>')
def role_details(role):
    if role in datasets:
        df = datasets[role]
        details = {
            'total_jobs': len(df),
            'avg_salary': (df['Min_sal'].mean() + df['Max_sal'].mean()) / 2,
            'avg_experience': df['Min_exp'].mean(),
            'top_locations': df['location'].value_counts().head(5).to_dict(),
            'top_companies': df['company_name'].value_counts().head(5).to_dict()
        }
        return jsonify(details)
    return jsonify({'error': 'Role not found'}), 404


@app.route('/api/process-with-spark')
def process_with_spark():
    """Process job market data with Spark and return statistics.
    This endpoint will show up as jobs in the Spark Web UI"""
    try:
        spark = get_spark_session()
        if not spark:
            return jsonify({'error': 'Spark not available'}), 400
        
        data_dir = 'final_datasets/final_datasets'
        results = []
        
        # Process a few datasets with Spark to show jobs in UI
        csv_files = [f for f in os.listdir(data_dir) if f.endswith('_final.csv')][:5]
        
        for csv_file in csv_files:
            try:
                file_path = os.path.join(data_dir, csv_file)
                role_name = csv_file.replace('_final.csv', '').replace('_', ' ').title()
                
                # Load with Spark and trigger a job by calling count()
                df = spark.read.option("header", "true").csv(file_path)
                row_count = df.count()  # This creates a Spark job visible in the UI
                
                results.append({
                    'role': role_name,
                    'rows': row_count,
                    'status': 'processed'
                })
            except:
                pass
        
        return jsonify({
            'status': 'success',
            'processed_roles': results,
            'spark_ui': 'http://127.0.0.1:4040'
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/spark')
def spark_ui():
    """Redirects to the local Spark UI. Ensure a Spark driver (local or cluster) is running
    and exposing the UI on the default driver port (4040).
    """
    return redirect('http://127.0.0.1:4040')

if __name__ == '__main__':
    # Initialize Spark session before starting Flask
    print("\n[Flask] Starting Job Market Dashboard with Spark Integration...")
    spark = initialize_spark_session()
    
    if spark:
        print("[Flask] Spark session initialized. UI will be available at http://127.0.0.1:4040")
    else:
        print("[Flask] Warning: Spark session could not be initialized")
    
    app.run(debug=False, port=5000, threaded=True)