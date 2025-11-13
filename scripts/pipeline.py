import pandas as pd
import json
from datetime import datetime
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import RunEvent, RunState, Run, Job, Dataset, DatasetFacet
from openlineage.client.facet_v2 import (
    SqlJobFacet,
    SchemaDatasetFacet,
    SchemaField,
    DataSourceDatasetFacet
)
import uuid

class DataPipeline:
    def __init__(self):
        self.client = OpenLineageClient(url="http://localhost:5000")
        self.namespace = "example_namespace"
        
    def create_sample_data(self):
        """Create sample CSV data files"""
        # Customer data
        customers = pd.DataFrame({
            'customer_id': [1, 2, 3, 4, 5],
            'name': ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'],
            'email': ['alice@example.com', 'bob@example.com', 'charlie@example.com', 
                     'diana@example.com', 'eve@example.com'],
            'signup_date': ['2023-01-15', '2023-02-20', '2023-03-10', '2023-04-05', '2023-05-12']
        })
        customers.to_csv('data/customers.csv', index=False)
        
        # Orders data
        orders = pd.DataFrame({
            'order_id': [101, 102, 103, 104, 105, 106],
            'customer_id': [1, 2, 1, 3, 2, 4],
            'product': ['Laptop', 'Mouse', 'Keyboard', 'Monitor', 'Headphones', 'Tablet'],
            'amount': [999.99, 29.99, 79.99, 299.99, 149.99, 399.99],
            'order_date': ['2023-06-01', '2023-06-02', '2023-06-03', '2023-06-04', '2023-06-05', '2023-06-06']
        })
        orders.to_csv('data/orders.csv', index=False)
        
        print("Sample data created successfully!")
        
    def emit_lineage_event(self, job_name, inputs, outputs, run_id, state=RunState.COMPLETE, sql=None):
        """Emit OpenLineage event to Marquez"""
        
        # Create job facets
        job_facets = {}
        if sql:
            job_facets['sql'] = SqlJobFacet(query=sql)
            
        # Create input datasets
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
                    fields=[SchemaField(name=field['name'], type=field['type']) 
                           for field in input_data['schema']]
                )
            
            input_datasets.append(Dataset(
                namespace=self.namespace,
                name=input_data['name'],
                facets=dataset_facets
            ))
        
        # Create output datasets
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
                    fields=[SchemaField(name=field['name'], type=field['type']) 
                           for field in output_data['schema']]
                )
            
            output_datasets.append(Dataset(
                namespace=self.namespace,
                name=output_data['name'],
                facets=dataset_facets
            ))
        
        # Create and emit the event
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
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/common"
        )
        
        self.client.emit(event)
        print(f"Emitted {state} event for job: {job_name}")
        
    def run_customer_analysis_pipeline(self):
        """Run a simple data transformation pipeline with lineage tracking"""
        
        run_id = str(uuid.uuid4())
        job_name = "customer_analysis_pipeline"
        
        # Define input datasets
        inputs = [
            {
                'name': 'customers',
                'source': 'file',
                'uri': 'file://./data/customers.csv',
                'schema': [
                    {'name': 'customer_id', 'type': 'integer'},
                    {'name': 'name', 'type': 'string'},
                    {'name': 'email', 'type': 'string'},
                    {'name': 'signup_date', 'type': 'date'}
                ]
            },
            {
                'name': 'orders',
                'source': 'file',
                'uri': 'file://./data/orders.csv',
                'schema': [
                    {'name': 'order_id', 'type': 'integer'},
                    {'name': 'customer_id', 'type': 'integer'},
                    {'name': 'product', 'type': 'string'},
                    {'name': 'amount', 'type': 'double'},
                    {'name': 'order_date', 'type': 'date'}
                ]
            }
        ]
        
        # Define output dataset
        outputs = [
            {
                'name': 'customer_summary',
                'source': 'file',
                'uri': 'file://./data/customer_summary.csv',
                'schema': [
                    {'name': 'customer_id', 'type': 'integer'},
                    {'name': 'name', 'type': 'string'},
                    {'name': 'email', 'type': 'string'},
                    {'name': 'total_orders', 'type': 'integer'},
                    {'name': 'total_spent', 'type': 'double'},
                    {'name': 'avg_order_value', 'type': 'double'}
                ]
            }
        ]
        
        # Emit START event
        self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.START)
        
        try:
            # Perform the actual data transformation
            customers_df = pd.read_csv('data/customers.csv')
            orders_df = pd.read_csv('data/orders.csv')
            
            # Calculate customer summary
            order_summary = orders_df.groupby('customer_id').agg({
                'order_id': 'count',
                'amount': ['sum', 'mean']
            })
            order_summary.columns = ['total_orders', 'total_spent', 'avg_order_value']
            order_summary = order_summary.reset_index()
            
            # Join with customer data
            customer_summary = customers_df.merge(order_summary, on='customer_id', how='left')
            customer_summary = customer_summary.fillna(0)
            
            # Save result
            customer_summary.to_csv('data/customer_summary.csv', index=False)
            
            print("Customer analysis pipeline completed successfully!")
            print(f"Generated customer summary with {len(customer_summary)} records")
            
            # Emit COMPLETE event
            self.emit_lineage_event(
                job_name, 
                inputs, 
                outputs, 
                run_id, 
                RunState.COMPLETE,
                sql="SELECT c.*, COUNT(o.order_id) as total_orders, SUM(o.amount) as total_spent, AVG(o.amount) as avg_order_value FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.customer_id"
            )
            
        except Exception as e:
            print(f"Pipeline failed: {str(e)}")
            # Emit FAIL event
            self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.FAIL)
            
    def run_product_analysis_pipeline(self):
        """Run another pipeline to show multiple job lineage"""
        
        run_id = str(uuid.uuid4())
        job_name = "product_analysis_pipeline"
        
        inputs = [
            {
                'name': 'orders',
                'source': 'file',
                'uri': 'file://./data/orders.csv',
                'schema': [
                    {'name': 'order_id', 'type': 'integer'},
                    {'name': 'customer_id', 'type': 'integer'},
                    {'name': 'product', 'type': 'string'},
                    {'name': 'amount', 'type': 'double'},
                    {'name': 'order_date', 'type': 'date'}
                ]
            }
        ]
        
        outputs = [
            {
                'name': 'product_performance',
                'source': 'file',
                'uri': 'file://./data/product_performance.csv',
                'schema': [
                    {'name': 'product', 'type': 'string'},
                    {'name': 'total_sales', 'type': 'double'},
                    {'name': 'order_count', 'type': 'integer'}
                ]
            }
        ]
        
        self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.START)
        
        try:
            orders_df = pd.read_csv('data/orders.csv')
            
            # Calculate product performance
            product_performance = orders_df.groupby('product').agg({
                'amount': 'sum',
                'order_id': 'count'
            })
            product_performance.columns = ['total_sales', 'order_count']
            product_performance = product_performance.reset_index()
            
            product_performance.to_csv('data/product_performance.csv', index=False)
            
            print("Product analysis pipeline completed successfully!")
            print(f"Generated product performance data for {len(product_performance)} products")
            
            self.emit_lineage_event(
                job_name, 
                inputs, 
                outputs, 
                run_id, 
                RunState.COMPLETE,
                sql="SELECT product, SUM(amount) as total_sales, COUNT(order_id) as order_count FROM orders GROUP BY product"
            )
            
        except Exception as e:
            print(f"Pipeline failed: {str(e)}")
            self.emit_lineage_event(job_name, inputs, outputs, run_id, RunState.FAIL)

if __name__ == "__main__":
    pipeline = DataPipeline()
    
    print("Creating sample data...")
    pipeline.create_sample_data()
    
    print("\nRunning customer analysis pipeline...")
    pipeline.run_customer_analysis_pipeline()
    
    print("\nRunning product analysis pipeline...")
    pipeline.run_product_analysis_pipeline()
    
    print("\nPipelines completed! Check Marquez UI at http://localhost:3000")
    print("API available at http://localhost:5000")