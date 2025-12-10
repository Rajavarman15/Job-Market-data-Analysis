import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import os
import numpy as np
from datetime import datetime

def load_and_process_data(folder_path):
    """Load and process all dataset files from the given folder"""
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
    """Calculate summary metrics for all roles"""
    role_metrics = []
    for role, df in datasets.items():
        metrics = {
            'Role': role,
            'Job Count': len(df),
            'Avg Min Salary': df['Min_sal'].mean(),
            'Avg Max Salary': df['Max_sal'].mean(),
            'Avg Experience': df['Min_exp'].mean(),
            'Most Common Location': df['location'].mode().iloc[0] if not df['location'].empty else 'N/A'
        }
        role_metrics.append(metrics)
    return pd.DataFrame(role_metrics)

def create_dashboard(datasets, role_summary, combined_df):
    """Create the main dashboard with multiple plots"""
    fig = make_subplots(
        rows=3, cols=2,
        subplot_titles=(
            'Average Salary Range by Role',
            'Job Count Distribution',
            'Average Experience Requirements',
            'Top Locations',
            'Experience vs Salary Correlation',
            'Industry Distribution'
        ),
        specs=[
            [{"type": "bar"}, {"type": "pie"}],
            [{"type": "bar"}, {"type": "bar"}],
            [{"type": "scatter"}, {"type": "pie"}]
        ],
        vertical_spacing=0.12,
        horizontal_spacing=0.1
    )

    # 1. Salary Range Plot
    fig.add_trace(
        go.Bar(
            name='Min Salary',
            x=role_summary['Role'],
            y=role_summary['Avg Min Salary'],
            marker_color='lightblue'
        ),
        row=1, col=1
    )
    fig.add_trace(
        go.Bar(
            name='Max Salary',
            x=role_summary['Role'],
            y=role_summary['Avg Max Salary'],
            marker_color='darkblue'
        ),
        row=1, col=1
    )

    # 2. Job Count Distribution
    fig.add_trace(
        go.Pie(
            labels=role_summary['Role'],
            values=role_summary['Job Count'],
            hole=0.3
        ),
        row=1, col=2
    )

    # 3. Experience Requirements
    fig.add_trace(
        go.Bar(
            x=role_summary['Role'],
            y=role_summary['Avg Experience'],
            marker_color='green'
        ),
        row=2, col=1
    )

    # 4. Top Locations
    location_counts = combined_df['location'].value_counts().head(10)
    fig.add_trace(
        go.Bar(
            x=location_counts.index,
            y=location_counts.values,
            marker_color='orange'
        ),
        row=2, col=2
    )

    # 5. Experience vs Salary Scatter Plot
    fig.add_trace(
        go.Scatter(
            x=combined_df['Min_exp'],
            y=combined_df['Min_sal'],
            mode='markers',
            marker=dict(
                color='purple',
                opacity=0.5
            ),
            name='Experience vs Salary'
        ),
        row=3, col=1
    )

    # 6. Industry Distribution
    industry_counts = combined_df['industry_type'].value_counts().head(10)
    fig.add_trace(
        go.Pie(
            labels=industry_counts.index,
            values=industry_counts.values,
            hole=0.3
        ),
        row=3, col=2
    )

    # Update layout
    fig.update_layout(
        height=1800,
        width=1500,
        showlegend=True,
        title_text="Indian Tech Job Market Analysis Dashboard",
        title_x=0.5,
        template='plotly_white'
    )

    # Update axes labels
    fig.update_xaxes(title_text="Role", row=1, col=1)
    fig.update_yaxes(title_text="Salary (₹)", row=1, col=1)
    fig.update_xaxes(title_text="Role", row=2, col=1)
    fig.update_yaxes(title_text="Years of Experience", row=2, col=1)
    fig.update_xaxes(title_text="Location", row=2, col=2)
    fig.update_yaxes(title_text="Number of Jobs", row=2, col=2)
    fig.update_xaxes(title_text="Years of Experience", row=3, col=1)
    fig.update_yaxes(title_text="Minimum Salary (₹)", row=3, col=1)

    # Rotate x-axis labels
    fig.update_xaxes(tickangle=45)

    return fig

def generate_insights(combined_df, role_summary):
    """Generate key insights from the data"""
    insights = []
    
    # Salary Insights
    top_paying_roles = role_summary.nlargest(5, 'Avg Max Salary')[['Role', 'Avg Max Salary']]
    insights.append("Top 5 Highest Paying Roles:")
    for _, row in top_paying_roles.iterrows():
        insights.append(f"- {row['Role']}: ₹{row['Avg Max Salary']:,.2f}")

    # Experience Insights
    avg_exp = combined_df['Min_exp'].mean()
    insights.append(f"\nAverage Experience Required: {avg_exp:.1f} years")

    # Location Insights
    top_locations = combined_df['location'].value_counts().head(5)
    insights.append("\nTop 5 Cities for Tech Jobs:")
    for city, count in top_locations.items():
        insights.append(f"- {city}: {count:,} positions")

    # Industry Insights
    top_industries = combined_df['industry_type'].value_counts().head(5)
    insights.append("\nTop 5 Industries:")
    for industry, count in top_industries.items():
        insights.append(f"- {industry}: {count:,} positions")

    return "\n".join(insights)

def create_html_report(fig, insights, role_summary, combined_df):
    """Create a complete HTML report with dashboard and insights"""
    html_content = f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>Indian Tech Job Market Analysis</title>
        <script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
        <style>
            body {{
                font-family: Arial, sans-serif;
                margin: 20px;
                background-color: #f5f5f5;
            }}
            .container {{
                max-width: 1600px;
                margin: 0 auto;
                background-color: white;
                padding: 20px;
                border-radius: 10px;
                box-shadow: 0 0 10px rgba(0,0,0,0.1);
            }}
            .header {{
                text-align: center;
                margin-bottom: 30px;
            }}
            .insights {{
                margin: 20px 0;
                padding: 20px;
                background-color: #f8f9fa;
                border-radius: 5px;
            }}
            .footer {{
                text-align: center;
                margin-top: 30px;
                color: #666;
            }}
        </style>
    </head>
    <body>
        <div class="container">
            <div class="header">
                <h1>Indian Tech Job Market Analysis</h1>
                <p>Analysis Date: {datetime.now().strftime('%B %d, %Y')}</p>
            </div>
            
            <div id="dashboard"></div>
            
            <div class="insights">
                <h2>Key Insights</h2>
                <pre>{insights}</pre>
            </div>
            
            <div class="footer">
                <p>Total Jobs Analyzed: {len(combined_df):,}</p>
                <p>Number of Unique Roles: {len(role_summary)}</p>
            </div>
        </div>
        
        <script>
            var plotlyData = {fig.to_json()};
            Plotly.newPlot('dashboard', plotlyData.data, plotlyData.layout);
        </script>
    </body>
    </html>
    """
    
    # Save the HTML file
    with open('job_market_analysis.html', 'w', encoding='utf-8') as f:
        f.write(html_content)

def main():
    # Load and process data
    datasets = load_and_process_data('final_datasets/final_datasets')
    
    # Create combined dataset
    combined_df = pd.concat([df.assign(Role=role) for role, df in datasets.items()], ignore_index=True)
    
    # Calculate summary metrics
    role_summary = create_summary_metrics(datasets)
    
    # Create dashboard
    dashboard = create_dashboard(datasets, role_summary, combined_df)
    
    # Generate insights
    insights = generate_insights(combined_df, role_summary)
    
    # Create and save HTML report
    create_html_report(dashboard, insights, role_summary, combined_df)
    
    print("Analysis complete! Open 'job_market_analysis.html' in your web browser to view the interactive dashboard.")

if __name__ == "__main__":
    main()