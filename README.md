# Orchestration Tools

This repository contains Docker Compose configurations for popular data orchestration tools, optimized for running on small machines with resource constraints.

## Available Tools

- **Apache Airflow** - Workflow orchestration platform for data engineering pipelines
- **Mage AI** - Modern data pipeline tool for transforming and integrating data

## Directory Structure

```
orchestration-tools/
├── airflow/
│   ├── docker-compose.yml
│   ├── .env
│   ├── dags/
│   │   ├── example_basic_workflow.py
│   │   └── example_branching_workflow.py
│   ├── logs/
│   ├── plugins/
│   └── config/
└── mageai/
    ├── docker-compose.yml
    └── mage_data/
```

---

## Apache Airflow

### Overview

Apache Airflow 3.1.1 configured with:
- CeleryExecutor with Redis message broker for distributed task execution
- PostgreSQL 17 as metadata database
- FAB (Flask-AppBuilder) authentication with default admin user (airflow/airflow)
- Separate API server, DAG processor, worker, and triggerer services (Airflow 3.x architecture)
- Two example DAGs demonstrating core Airflow 3.x capabilities
- No resource limits (uses available system resources)

### Architecture Diagram

```mermaid
graph TB
    subgraph "Airflow 3.1.1 - CeleryExecutor Architecture"
        subgraph "User Interface"
            UI[Web UI<br/>Port 8080<br/>airflow/airflow]
        end

        subgraph "Core Services"
            API[API Server<br/>REST API & Web UI<br/>Port 8080]
            SCH[Scheduler<br/>DAG Scheduling<br/>Task Queueing]
            DAG[DAG Processor<br/>Parse DAG Files<br/>Update Metadata]
            TRIG[Triggerer<br/>Deferrable Tasks<br/>Async Operations]
        end

        subgraph "Execution Layer"
            REDIS[(Redis<br/>Message Broker<br/>Port 6379)]
            WORKER[Celery Worker<br/>Task Execution<br/>Multiple Processes]
        end

        subgraph "Storage Layer"
            PG[(PostgreSQL 17<br/>Metadata DB<br/>Port 5432)]
            DAGS[DAGs Folder<br/>./dags/<br/>Python Files]
            LOGS[Logs Folder<br/>./logs/<br/>Task Logs]
        end
    end

    UI --> API
    API --> PG
    SCH --> PG
    SCH --> REDIS
    DAG --> PG
    DAG --> DAGS
    WORKER --> REDIS
    WORKER --> PG
    WORKER --> DAGS
    WORKER --> LOGS
    TRIG --> PG
    API -.HTTP.-> WORKER

    style API fill:#4da6ff
    style SCH fill:#4da6ff
    style DAG fill:#4da6ff
    style WORKER fill:#66cc66
    style REDIS fill:#ff6666
    style PG fill:#ff9933
    style UI fill:#9966ff
    style TRIG fill:#4da6ff
```

**Component Flow:**
1. **User** accesses Web UI through API Server (port 8080)
2. **DAG Processor** scans `./dags/` folder and updates metadata in PostgreSQL
3. **Scheduler** reads DAGs from PostgreSQL and queues tasks to Redis
4. **Celery Worker** picks up tasks from Redis queue and executes them
5. **Worker** writes task logs to `./logs/` folder
6. **Triggerer** handles deferrable/async tasks
7. **PostgreSQL** stores all metadata (DAG runs, task instances, connections, etc.)
8. **Redis** acts as message broker for distributed task execution

### Quick Start

1. Navigate to the Airflow directory:
```bash
cd airflow
```

2. Initialize the environment (first time only):
```bash
docker-compose up airflow-init
```

3. Start Airflow:
```bash
docker-compose up -d
```

4. Access the Airflow UI:
   - URL: http://localhost:8080
   - Username: `airflow`
   - Password: `airflow`

5. Stop Airflow:
```bash
docker-compose down
```

6. Stop and remove all data (including database):
```bash
docker-compose down -v
```

### Example DAGs

#### 1. Basic Workflow (`example_basic_workflow.py`)

Demonstrates fundamental Airflow concepts:
- **TaskFlow API** with `@task` decorator
- **ETL pattern** (Extract, Transform, Load)
- **XCom** data passing between tasks
- **Task dependencies** (linear workflow)
- **Scheduling** with `@daily` cron expression

**Schedule:** Daily at midnight

#### 2. Branching Workflow (`example_branching_workflow.py`)

Demonstrates advanced Airflow features:
- **Branching logic** with `@task.branch` decorator
- **Conditional execution** based on data values
- **Task groups** for organizing related tasks
- **Multiple execution paths** (low/normal/high value scenarios)
- **Trigger rules** (`none_failed_min_one_success`)

**Schedule:** Every 6 hours

### Configuration

Modify [airflow/.env](airflow/.env) to customize:
- `AIRFLOW_UID`: User ID for file permissions (default: 50000)
- `_AIRFLOW_WWW_USER_USERNAME`: Admin username (default: airflow)
- `_AIRFLOW_WWW_USER_PASSWORD`: Admin password (default: airflow)
- `_PIP_ADDITIONAL_REQUIREMENTS`: Additional Python packages to install

The admin user is automatically created during the initialization step.

### Adding Custom DAGs

1. Place your DAG files in the `airflow/dags/` directory
2. Airflow will automatically detect and load them (may take a few minutes)
3. Refresh the Airflow UI to see your new DAGs

### Useful Commands

```bash
# View logs
docker-compose logs -f airflow-scheduler
docker-compose logs -f airflow-apiserver  # API server logs
docker-compose logs -f airflow-worker     # Worker logs

# Access Airflow CLI
docker-compose run --rm airflow-cli airflow dags list

# Trigger a DAG manually
docker-compose run --rm airflow-cli airflow dags trigger example_basic_workflow

# Test a specific task
docker-compose run --rm airflow-cli airflow tasks test example_basic_workflow extract 2024-01-01
```

### Learning Resources

- **[Airflow Core Concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html)** - Understanding DAGs, Tasks, Operators, and more
- **[Airflow TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)** - Modern way to write DAGs (used in example DAGs)
- **[Airflow 3.x Documentation](https://airflow.apache.org/docs/apache-airflow/stable/index.html)** - Complete reference guide
- **[Docker Deployment Guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)** - Official Docker setup guide
- **[CeleryExecutor Guide](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/celery.html)** - Understanding distributed execution

---

## Mage AI

### Overview

Mage AI configured with:
- PostgreSQL 17 as metadata database
- Persistent storage for pipelines and data
- No resource limits (uses available system resources)

### Architecture Diagram

```mermaid
graph TB
    subgraph "Mage AI Architecture"
        subgraph "User Interface"
            UI[Web UI<br/>Port 6789<br/>Interactive IDE]
        end

        subgraph "Core Service"
            MAGE[Mage Server<br/>Pipeline Execution<br/>Port 6789]
        end

        subgraph "Storage Layer"
            PG[(PostgreSQL 17<br/>Metadata DB<br/>Port 5432)]
            DATA[Mage Data<br/>./mage_data/<br/>Pipelines & Config]
        end
    end

    UI --> MAGE
    MAGE --> PG
    MAGE --> DATA

    style MAGE fill:#7c3aed
    style PG fill:#ff9933
    style DATA fill:#10b981
    style UI fill:#9966ff
```

**Component Flow:**
1. **User** accesses interactive IDE through Web UI (port 6789)
2. **Mage Server** executes data pipelines and transformations
3. **PostgreSQL** stores metadata and pipeline configurations
4. **Mage Data** folder contains all pipeline code and data artifacts

### Quick Start

1. Navigate to the Mage AI directory:
```bash
cd mageai
```

2. Start Mage AI:
```bash
docker-compose up -d
```

3. Access the Mage AI UI:
   - URL: http://localhost:6789
   - Email: `admin@admin.com`
   - Password: `admin`

   **Important:** Change the default password immediately after first login by going to Settings → Workspace → Users

4. Stop Mage AI:
```bash
docker-compose down
```

5. Stop and remove all data:
```bash
docker-compose down -v
```

### Features

- **Interactive pipeline development** with browser-based IDE
- **Built-in data integrations** for various sources and destinations
- **Real-time testing** of data transformations
- **Notebook-style interface** for data exploration
- **Git integration** for version control

### Working with Pipelines

All pipeline data is stored in `mageai/mage_data/` which is mounted as a volume. This ensures your pipelines persist across container restarts.

---

## System Requirements

### Minimum Requirements
- **RAM:** 4GB available
- **CPU:** 2 cores
- **Disk:** 10GB free space
- **Docker:** 20.10.0 or higher
- **Docker Compose:** 2.0.0 or higher

### Recommended Requirements
- **RAM:** 8GB+ (for running both tools simultaneously)
- **CPU:** 4+ cores
- **Disk:** 20GB+ free space

**Note:** Resource limits have been removed from the Docker Compose files. The services will use as much CPU and memory as they need based on your workload. Monitor your system resources and adjust Docker Desktop settings if needed.

## Troubleshooting

### Airflow

**Issue: Permission errors on startup**
```bash
# Fix: Set correct AIRFLOW_UID in .env file
echo "AIRFLOW_UID=$(id -u)" >> airflow/.env
docker-compose down -v
docker-compose up airflow-init
docker-compose up -d
```

**Issue: High memory usage**
- The services now run without resource limits
- If needed, you can add resource limits back to the docker-compose files
- CeleryExecutor uses more memory than LocalExecutor but provides better scalability
- Consider reducing the number of Celery workers if memory is constrained

**Issue: DAGs not appearing**
- Wait 2-3 minutes for DAG parsing by the DAG processor
- Check DAG processor logs: `docker-compose logs airflow-dag-processor`
- Make sure DAGs are unpaused in the UI
- Verify DAG files have no syntax errors

**Issue: Celery worker not picking up tasks**
- Check worker logs: `docker-compose logs airflow-worker`
- Check Redis connectivity: `docker-compose logs redis`
- Verify Celery broker URL is correct in environment variables
- Restart services: `docker-compose restart airflow-worker`

### Mage AI

**Issue: Cannot connect to database**
```bash
# Check if PostgreSQL is healthy
docker-compose ps
docker-compose logs postgres-mage
```

**Issue: Port already in use**
```bash
# Change the port in docker-compose.yml
# Replace "6789:6789" with "6790:6789" (or any available port)
```

## Contributing

Feel free to add more orchestration tools or improve existing configurations!

## License

MIT
