# Ride Analytics — Incremental Data Engineering Platform



A modular data engineering project that processes ride-hailing data through a Bronze, Silver, and Gold architecture. It demonstrates batch ingestion, Change Data Capture (CDC), incremental processing, analytics publication, data quality validation, and workflow orchestration using Apache Airflow.



## Project Overview



Ride Analytics is designed to demonstrate how a data platform can process operational ride data and publish analytics-ready datasets.



The platform includes:



\- Modular Python data engineering components.

\- PostgreSQL for operational data storage.

\- MinIO for S3-compatible object storage.

\- Bronze, Silver, and Gold data layers.

\- Incremental CDC processing.

\- Versioned Silver data publication.

\- Gold analytics generation and manifest-based verification.

\- Apache Airflow orchestration.

\- Unit tests and code-quality checks.



## Architecture



```mermaid

flowchart TD

&#x20;   A\[Ride Data Sources] --> B\[PostgreSQL]

&#x20;   B --> C\[Bronze CDC Ingestion]

&#x20;   C --> D\[MinIO Object Storage]

&#x20;   D --> E\[Incremental Silver Processing]

&#x20;   E --> F\[Silver Data Snapshots]

&#x20;   F --> G\[Gold Analytics Publication]

&#x20;   G --> H\[Gold Parquet Datasets]

&#x20;   G --> I\[Gold Manifest]

&#x20;   J\[Apache Airflow] --> C

&#x20;   J --> E

&#x20;   J --> G

&#x20;   J --> K\[Publication Verification]

&#x20;   I --> K

&#x20;   H --> K

```



## Technology Stack



| Area | Technologies |

|---|---|

| Programming | Python |

| Database | PostgreSQL 16 |

| Object storage | MinIO |

| Orchestration | Apache Airflow 2.9.0 |

| Analytics processing | Pandas, NumPy, PyArrow |

| Data formats | JSON, Parquet |

| Containers | Docker, Docker Compose |

| Testing | Pytest |

| Code quality | Ruff |

| Configuration | Python dotenv |



## Data Architecture



The platform follows a Medallion Architecture.



### Bronze Layer



The Bronze layer handles incoming operational data and incremental CDC batches.



Responsibilities include:



\- Reading source records.

\- Identifying incremental changes.

\- Capturing CDC batches.

\- Persisting ingested data in object storage.



### Silver Layer



The Silver layer processes Bronze CDC batches and produces validated, versioned datasets.



Responsibilities include:



\- Applying incremental changes.

\- Handling insert, update, and delete operations.

\- Maintaining record consistency.

\- Handling CDC conflicts and older records.

\- Publishing versioned Silver snapshots.



### Gold Layer



The Gold layer publishes analytics-ready datasets for business reporting and analysis.



| Dataset | Verified rows |

|---|---:|

| daily\_ride\_kpis | 366 |

| revenue\_analytics | 1,830 |

| driver\_performance | 2,000 |

| vehicle\_utilization | 2,000 |

| customer\_analytics | 10,000 |

| city\_performance | 15 |

| \*\*Total\*\* | \*\*16,211\*\* |



Gold publication produces a manifest that identifies the publication run and its source Silver manifest.



## Airflow Orchestration



The project includes an Airflow DAG:



`ride\_analytics\_incremental\_pipeline`



The DAG executes four sequential tasks:



1\. `incremental\_bronze` — ingests the next CDC batch.

2\. `incremental\_silver` — applies incremental changes and publishes Silver data.

3\. `publish\_gold` — generates analytics datasets and a Gold manifest.

4\. `verify\_gold` — independently verifies the published Gold datasets.



The DAG uses:



\- Apache Airflow 2.9.0.

\- LocalExecutor.

\- A dedicated PostgreSQL metadata database.

\- Two retries with a two-minute retry delay.

\- A maximum of one active DAG run.

\- Manual triggering (`schedule=None`).



## Project Structure



```text

Ride-Analytics/

│

├── airflow/

│   ├── dags/

│   │   └── ride\_analytics\_incremental\_pipeline.py

│   ├── Dockerfile

│   └── docker-compose.yml

│

├── config/

├── dashboard/

├── data/

├── docs/

├── n8n/

│

├── scripts/

│   ├── generate\_data.py

│   ├── initialize\_storage.py

│   ├── initialize\_cdc\_baseline.py

│   ├── verify\_gold\_publication.py

│   └── verify\_operational\_gold\_metrics.py

│

├── sql/

│

├── src/

│   └── ride\_analytics/

│       ├── ai/

│       ├── analytics/

│       ├── catalog/

│       ├── cdc/

│       ├── chatbot/

│       ├── database/

│       ├── gold/

│       ├── ingestion/

│       ├── lambda\_functions/

│       ├── monitoring/

│       ├── orchestration/

│       ├── processing/

│       ├── security/

│       └── storage/

│

├── tests/

│   └── unit/

│

├── .env.example

├── .gitignore

├── docker-compose.yml

├── docker-compose.minio.yml

├── pyproject.toml

└── README.md

```



## Local Setup



### Prerequisites



Install the following:



\- Python 3.11

\- Docker Desktop

\- Git



### 1. Clone the repository



```powershell

git clone https://github.com/YOUR\_USERNAME/Ride-Analytics.git

cd Ride-Analytics

```



### 2. Create a virtual environment



```powershell

python -m venv .venv

.\\.venv\\Scripts\\Activate.ps1

```



### 3. Install dependencies



```powershell

python -m pip install --upgrade pip

pip install -e ".\[dev]"

```



### 4. Configure environment variables



```powershell

Copy-Item .env.example .env

notepad .env

```



Replace the placeholder passwords and secrets with your own local values. Do not commit `.env` to GitHub.



### 5. Start the services



Validate the combined Docker Compose configuration:



```powershell

docker compose -p ride-analytics `

&#x20; -f .\\docker-compose.yml `

&#x20; -f .\\docker-compose.minio.yml `

&#x20; -f .\\airflow\\docker-compose.yml `

&#x20; config --quiet

```



Start PostgreSQL and MinIO:



```powershell

docker compose -p ride-analytics `

&#x20; -f .\\docker-compose.yml `

&#x20; -f .\\docker-compose.minio.yml `

&#x20; up -d

```



Initialize the separate Airflow metadata database:



```powershell

docker compose -p ride-analytics `

&#x20; -f .\\docker-compose.yml `

&#x20; -f .\\docker-compose.minio.yml `

&#x20; -f .\\airflow\\docker-compose.yml `

&#x20; up -d airflow-postgres

```



Run Airflow initialization:



```powershell

docker compose -p ride-analytics `

&#x20; -f .\\docker-compose.yml `

&#x20; -f .\\docker-compose.minio.yml `

&#x20; -f .\\airflow\\docker-compose.yml `

&#x20; run --rm airflow-init

```



Start the Airflow webserver and scheduler:



```powershell

docker compose -p ride-analytics `

&#x20; -f .\\docker-compose.yml `

&#x20; -f .\\docker-compose.minio.yml `

&#x20; -f .\\airflow\\docker-compose.yml `

&#x20; up -d airflow-webserver airflow-scheduler

```



## Access the Services



| Service | Local URL |

|---|---|

| Airflow UI | http://localhost:8081 |

| MinIO Console | http://localhost:9001 |

| MinIO API | http://localhost:9000 |

| Ride Analytics PostgreSQL | localhost:5432 |



Airflow credentials are configured through the `.env` file.



## Running the Pipeline



Open the Airflow UI and locate:



`ride\_analytics\_incremental\_pipeline`



Trigger the DAG manually.



The expected execution order is:



```text

incremental\_bronze

&#x20;       |

&#x20;       v

incremental\_silver

&#x20;       |

&#x20;       v

publish\_gold

&#x20;       |

&#x20;       v

verify\_gold

```



Check the task logs and ensure that all four tasks complete successfully.



## Data Verification



Verify a Gold publication using its generated run ID:



```powershell

python .\\scripts\\verify\_gold\_publication.py YOUR\_GOLD\_RUN\_ID

```



Run the operational Gold metrics validation:



```powershell

python .\\scripts\\verify\_operational\_gold\_metrics.py

```



The publication verifier checks the datasets against the Gold manifest. The operational validation checks consistency between driver, vehicle, and ride metrics.



## Testing



Run the unit test suite:



```powershell

pytest

```



Run Ruff:



```powershell

ruff check .

ruff format --check .

```



## Verified Results



The following results were verified in the local environment on December 24, 2026:



\- 50 automated tests passed.

\- Ruff checks and formatting checks passed.

\- The incremental Airflow DAG completed successfully.

\- All four Airflow tasks completed successfully.

\- Gold publication verification passed.

\- All six Gold datasets were verified.

\- Total Gold records verified: \*\*16,211\*\*.

\- Operational driver and vehicle metric consistency validation passed.



These results describe the tested local run and are not a guarantee about future runs with different input data.



## Engineering Concepts Demonstrated



\- Medallion Architecture.

\- Change Data Capture (CDC).

\- Incremental data processing.

\- Data quality and consistency validation.

\- Versioned data publication.

\- Manifest-based verification.

\- Object storage integration.

\- Workflow orchestration.

\- Containerized data infrastructure.

\- Automated testing and code quality.


## Project Screenshots

### Airflow Pipeline Success
![Airflow Pipeline Success](screenshots/airflow_pipeline_success.png)

### Airflow DAG Graph
![Airflow DAG Graph](screenshots/airflow_dag_graph.png)

### MinIO Data Lake
![MinIO Data Lake](screenshots/minio_data_lake.png)



## Future Improvements



\- Build an interactive analytics dashboard.

\- Add more advanced monitoring and alerting.

\- Add automated pipeline scheduling.

\- Extend data quality rules and anomaly detection.

\- Add cloud deployment configurations.

\- Add CI/CD automation.



## Author



\*\*Sushanth Gundati\*\*



GitHub: https://github.com/sushanthg2205



LinkedIn: https://www.linkedin.com/in/sushanth-reddy114703276/



\---



\*This project is developed as a hands-on data engineering portfolio project.\*




