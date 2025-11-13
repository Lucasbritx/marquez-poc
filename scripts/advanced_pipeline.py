#!/usr/bin/env python3
"""
Advanced data pipeline example showing more complex lineage scenarios
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import RunEvent, RunState, Run, Job, Dataset
from openlineage.client.facet_v2 import (
    SqlJobFacet,
    SchemaDatasetFacet,
    SchemaField,
    DataSourceDatasetFacet,
    DocumentationDatasetFacet
)
import uuid
import time

class AdvancedPipeline:
    def __init__(self):
        self.client = OpenLineageClient(url="http://localhost:5000")
        self.namespace = "advanced_analytics"
        
    def create_time_series_data(self):
        """Create time series data for more complex lineage"""
        
        # Sales data over time
        dates = pd.date_range(start='2023-01-01', end='2023-12-31', freq='D')
        sales_data = []
        
        products = ['Laptop', 'Mouse', 'Keyboard', 'Monitor', 'Headphones']
        regions = ['North', 'South', 'East', 'West']
        
        for date in dates:
            for product in products:
                for region in regions:
                    # Simulate seasonal patterns
                    base_sales = 100 + (date.dayofyear % 365) / 10
                    sales = max(0, int(base_sales + np.random.normal(0, 20)))
                    
                    sales_data.append({
                        'date': date.strftime('%Y-%m-%d'),
                        'product': product,
                        'region': region,
                        'sales_amount': sales,
                        'units_sold': max(1, int(sales / 50))
                    })
        
        sales_df = pd.DataFrame(sales_data)
        sales_df.to_csv('data/daily_sales.csv', index=False)
        
        # Customer feedback data
        feedback_data = []
        for i in range(1000):
            feedback_data.append({
                'feedback_id': i + 1,
                'customer_id': np.random.randint(1, 100),
                'product': np.random.choice(products),
                'rating': np.random.randint(1, 6),
                'feedback_date': np.random.choice(dates).strftime('%Y-%m-%d'),
                'comment': f"Sample feedback {i + 1}"
            })
        
        feedback_df = pd.DataFrame(feedback_data)
        feedback_df.to_csv('data/customer_feedback.csv', index=False)
        
        print("Time series data created successfully!")
        
    def emit_lineage_event(self, job_name, inputs, outputs, run_id, state=RunState.COMPLETE, sql=None, description=None):
        """Enhanced lineage event emission with documentation"""
        
        job_facets = {}
        if sql:
            job_facets['sql'] = SqlJobFacet(query=sql)
            
        input_datasets = []
        for input_data in inputs:
            dataset_facets = {
                'dataSource': DataSourceDatasetFacet(
                    name=input_data['source'],
                    uri=input_data['uri']
                )
            }
            if 'schema' in input_data:
                dataset_facets['schema'] = SchemaDatasetFacet(
                    fields=[SchemaField(name=field['name'], type=field['type'], description=field.get('description', '')) 
                           for field in input_data['schema']]
                )
            
            if 'description' in input_data:
                dataset_facets['documentation'] = DocumentationDatasetFacet(
                    description=input_data['description']
                )
            
            input_datasets.append(Dataset(
                namespace=self.namespace,
                name=input_data['name'],
                facets=dataset_facets
            ))
        
        output_datasets = []
        for output_data in outputs:
            dataset_facets = {
                'dataSource': DataSourceDatasetFacet(
                    name=output_data['source'],
                    uri=output_data['uri']
                )
            }
            if 'schema' in output_data:
                dataset_facets['schema'] = SchemaDatasetFacet(
                    fields=[SchemaField(name=field['name'], type=field['type'], description=field.get('description', '')) 
                           for field in output_data['schema']]
                )
            
            if 'description' in output_data:
                dataset_facets['documentation'] = DocumentationDatasetFacet(
                    description=output_data['description']
                )
            
            output_datasets.append(Dataset(
                namespace=self.namespace,
                name=output_data['name'],
                facets=dataset_facets
            ))
        
        event = RunEvent(
            eventType=state,
            eventTime=datetime.now().isoformat() + 'Z',
            run=Run(runId=run_id),
            job=Job(
                namespace=self.namespace,
                name=job_name,
                facets=job_facets
            ),
            inputs=input_datasets,
            outputs=output_datasets,
            producer="marquez-demo-advanced"
        )
        
        self.client.emit(event)
        print(f"Emitted {state} event for job: {job_name}")
        
    def run_monthly_aggregation_pipeline(self):
        """Aggregate daily sales to monthly summaries"""
        
        run_id = str(uuid.uuid4())
        job_name = "monthly_sales_aggregation"
        
        inputs = [{
            'name': 'daily_sales',
            'source': 'file',
            'uri': 'file://./data/daily_sales.csv',
            'description': 'Daily sales data with product, region, and sales metrics',
            'schema': [
                {'name': 'date', 'type': 'date', 'description': 'Sale date'},
                {'name': 'product', 'type': 'string', 'description': 'Product name'},
                {'name': 'region', 'type': 'string', 'description': 'Sales region'},
                {'name': 'sales_amount', 'type': 'double', 'description': 'Sales amount in USD'},
                {'name': 'units_sold', 'type': 'integer', 'description': 'Number of units sold'}
            ]
        }]
        
        outputs = [{
            'name': 'monthly_sales_summary',
            'source': 'file',
            'uri': 'file://./data/monthly_sales_summary.csv',
            'description': 'Monthly aggregated sales data by product and region',
            'schema': [
                {'name': 'year_month', 'type': 'string', 'description': 'Year and month (YYYY-MM)'},
                {'name': 'product', 'type': 'string', 'description': 'Product name'},
                {'name': 'region', 'type': 'string', 'description': 'Sales region'},
                {'name': 'total_sales', 'type': 'double', 'description': 'Total sales amount for the month'},
                {'name': 'total_units', 'type': 'integer', 'description': 'Total units sold for the month'},
                {'name': 'avg_daily_sales', 'type': 'double', 'description': 'Average daily sales for the month'}
            ]
        }]
        
        self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.START)
        
        try:
            daily_sales = pd.read_csv('data/daily_sales.csv')
            daily_sales['date'] = pd.to_datetime(daily_sales['date'])
            daily_sales['year_month'] = daily_sales['date'].dt.strftime('%Y-%m')
            
            monthly_summary = daily_sales.groupby(['year_month', 'product', 'region']).agg({
                'sales_amount': ['sum', 'mean'],
                'units_sold': 'sum'
            })
            
            monthly_summary.columns = ['total_sales', 'avg_daily_sales', 'total_units']
            monthly_summary = monthly_summary.reset_index()
            
            monthly_summary.to_csv('data/monthly_sales_summary.csv', index=False)
            
            print(f"Monthly aggregation completed: {len(monthly_summary)} records")
            
            self.emit_lineage_event(
                job_name, inputs, outputs, run_id, RunState.COMPLETE,
                sql="SELECT DATE_FORMAT(date, '%Y-%m') as year_month, product, region, SUM(sales_amount) as total_sales, AVG(sales_amount) as avg_daily_sales, SUM(units_sold) as total_units FROM daily_sales GROUP BY year_month, product, region"
            )
            
        except Exception as e:
            print(f"Monthly aggregation failed: {str(e)}")
            self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.FAIL)
            
    def run_product_insights_pipeline(self):
        """Generate product insights from sales and feedback data"""
        
        run_id = str(uuid.uuid4())
        job_name = "product_insights_generation"
        
        inputs = [
            {
                'name': 'monthly_sales_summary',
                'source': 'file',
                'uri': 'file://./data/monthly_sales_summary.csv',
                'description': 'Monthly sales summary by product and region'
            },
            {
                'name': 'customer_feedback',
                'source': 'file',
                'uri': 'file://./data/customer_feedback.csv',
                'description': 'Customer feedback and ratings data',
                'schema': [
                    {'name': 'feedback_id', 'type': 'integer'},
                    {'name': 'customer_id', 'type': 'integer'},
                    {'name': 'product', 'type': 'string'},
                    {'name': 'rating', 'type': 'integer', 'description': 'Rating from 1-5'},
                    {'name': 'feedback_date', 'type': 'date'},
                    {'name': 'comment', 'type': 'string'}
                ]
            }
        ]
        
        outputs = [{
            'name': 'product_insights',
            'source': 'file',
            'uri': 'file://./data/product_insights.csv',
            'description': 'Combined insights including sales performance and customer satisfaction',
            'schema': [
                {'name': 'product', 'type': 'string'},
                {'name': 'total_revenue', 'type': 'double', 'description': 'Total revenue across all months'},
                {'name': 'avg_monthly_revenue', 'type': 'double'},
                {'name': 'avg_customer_rating', 'type': 'double'},
                {'name': 'feedback_count', 'type': 'integer'},
                {'name': 'performance_score', 'type': 'double', 'description': 'Composite score based on sales and ratings'}
            ]
        }]
        
        self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.START)
        
        try:
            # Load data
            monthly_sales = pd.read_csv('data/monthly_sales_summary.csv')
            feedback = pd.read_csv('data/customer_feedback.csv')
            
            # Calculate sales metrics
            sales_metrics = monthly_sales.groupby('product').agg({
                'total_sales': ['sum', 'mean']
            })
            sales_metrics.columns = ['total_revenue', 'avg_monthly_revenue']
            sales_metrics = sales_metrics.reset_index()
            
            # Calculate feedback metrics
            feedback_metrics = feedback.groupby('product').agg({
                'rating': 'mean',
                'feedback_id': 'count'
            })
            feedback_metrics.columns = ['avg_customer_rating', 'feedback_count']
            feedback_metrics = feedback_metrics.reset_index()
            
            # Combine insights
            insights = sales_metrics.merge(feedback_metrics, on='product', how='left')
            insights['avg_customer_rating'] = insights['avg_customer_rating'].fillna(3.0)
            insights['feedback_count'] = insights['feedback_count'].fillna(0)
            
            # Calculate performance score (normalized combination of revenue and rating)
            max_revenue = insights['total_revenue'].max()
            insights['revenue_score'] = insights['total_revenue'] / max_revenue
            insights['rating_score'] = insights['avg_customer_rating'] / 5.0
            insights['performance_score'] = (insights['revenue_score'] * 0.7 + insights['rating_score'] * 0.3)
            
            # Drop intermediate columns
            insights = insights.drop(['revenue_score', 'rating_score'], axis=1)
            
            insights.to_csv('data/product_insights.csv', index=False)
            
            print(f"Product insights generated for {len(insights)} products")
            
            self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.COMPLETE)
            
        except Exception as e:
            print(f"Product insights generation failed: {str(e)}")
            self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.FAIL)

if __name__ == "__main__":
    pipeline = AdvancedPipeline()
    
    print("Creating time series data...")
    pipeline.create_time_series_data()
    
    print("\nRunning monthly aggregation pipeline...")
    pipeline.run_monthly_aggregation_pipeline()
    
    # Add a small delay to show temporal progression
    time.sleep(2)
    
    print("\nRunning product insights pipeline...")
    pipeline.run_product_insights_pipeline()
    
    print("\nAdvanced pipelines completed!")
    print("Check the lineage graph in Marquez UI to see the data flow.")