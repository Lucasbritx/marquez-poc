# Marquez Data Lineage Demo

This project demonstrates how to use Marquez for data lineage tracking with OpenLineage integration. You'll learn about:

- Setting up Marquez with Docker
- Creating data pipelines that emit lineage events
- Visualizing data lineage in the Marquez UI
- Understanding data dependencies and transformations

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Data Sources  │    │   Python Jobs   │    │     Marquez     │
│                 │    │                 │    │                 │
│ • customers.csv │───▶│ • Customer      │───▶│ • API Server    │
│ • orders.csv    │    │   Analysis      │    │ • PostgreSQL    │
│ • feedback.csv  │    │ • Product       │    │ • Web UI        │
│                 │    │   Insights      │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Quick Start

### 1. Start Marquez Services

```bash
cd marquez-lineage-demo
docker-compose up -d
```

Wait for all services to be healthy:
```bash
docker-compose ps
```

### 2. Install Python Dependencies

```bash
pip install -r requirements.txt
```

### 3. Run the Data Pipelines

Basic pipeline example:
```bash
cd scripts
python pipeline.py
```

Advanced pipeline with time series data:
```bash
python advanced_pipeline.py
```

### 4. Explore the Lineage

- **Marquez Web UI**: http://localhost:3000
- **Marquez API**: http://localhost:5000

## What You'll See

### In the Web UI

1. **Datasets**: View all datasets with their schemas and metadata
2. **Jobs**: See pipeline executions and their status
3. **Lineage Graph**: Interactive visualization showing data flow
4. **Run History**: Track pipeline executions over time

### Key Concepts Demonstrated

#### Data Lineage
- **Upstream Dependencies**: See which datasets feed into transformations
- **Downstream Impact**: Understand what gets affected by changes
- **Cross-Job Dependencies**: Track data flow between different processes

#### Metadata Tracking
- **Schema Evolution**: Track changes in data structure
- **Data Quality**: Monitor pipeline success/failure
- **Documentation**: Embed descriptions and context

## Pipeline Examples

### Basic Pipeline (`pipeline.py`)
- Reads customer and order data
- Creates customer summary with order statistics
- Generates product performance metrics
- Shows simple parent-child dataset relationships

### Advanced Pipeline (`advanced_pipeline.py`)
- Creates time series sales data
- Performs monthly aggregations
- Combines sales with customer feedback
- Demonstrates multi-step transformations

## Project Structure

```
marquez-lineage-demo/
├── docker-compose.yml          # Marquez services
├── config/
│   └── marquez.yml            # Marquez configuration
├── data/                      # Generated datasets
├── scripts/
│   ├── pipeline.py            # Basic lineage example
│   └── advanced_pipeline.py   # Advanced scenarios
├── requirements.txt           # Python dependencies
└── README.md                 # This file
```

## Learning Objectives

### 1. Understanding Data Lineage
- **Column-level lineage**: Track which input columns affect outputs
- **Temporal lineage**: See how data evolves over time
- **Impact analysis**: Understand downstream effects of changes

### 2. OpenLineage Integration
- **Event emission**: Learn how to send lineage events
- **Facets**: Understand metadata enrichment
- **Job lifecycle**: Track START, COMPLETE, and FAIL states

### 3. Marquez Features
- **Graph visualization**: Navigate complex data dependencies  
- **Search and discovery**: Find datasets and their usage
- **API integration**: Programmatic access to lineage data

## Troubleshooting

### Services won't start
```bash
# Check Docker logs
docker-compose logs marquez
docker-compose logs postgres

# Reset everything
docker-compose down -v
docker-compose up -d
```

### Python import errors
```bash
# Ensure you're in the project directory
cd marquez-lineage-demo

# Install dependencies
pip install -r requirements.txt
```

### No data in UI
```bash
# Run the pipelines
cd scripts
python pipeline.py
python advanced_pipeline.py

# Check if events are being sent
curl http://localhost:5000/api/v1/namespaces
```

## Next Steps

1. **Modify the pipelines** to track your own data transformations
2. **Add more metadata** using additional OpenLineage facets
3. **Integrate with real data sources** (databases, cloud storage)
4. **Set up monitoring** for data quality and pipeline health
5. **Explore advanced features** like data quality metrics and alerting

## Resources

- [Marquez Documentation](https://marquezproject.github.io/marquez/)
- [OpenLineage Specification](https://openlineage.io/)
- [OpenLineage Python Client](https://github.com/OpenLineage/OpenLineage/tree/main/client/python)

## License

This demo project is for educational purposes. Marquez and OpenLineage are open source projects with their own licenses.