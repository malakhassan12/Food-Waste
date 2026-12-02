# Food Waste Intelligence Platform

A data engineering platform for food loss and waste analysis. The project uses Apache Airflow to orchestrate the pipeline, Kafka to move records, Spark to build analytics layers, PostgreSQL to store results, and Apache Superset for dashboards.\n\n## Project website and data source\n\n- **Project website:** [Food Waste Intelligence](https://food-waste-project.ai.studio/)\n- **Root food loss and waste dataset:** [FAO Food Loss and Waste Database](https://www.fao.org/platform-food-loss-waste/flw-data/en/)

## Pipeline overview

The DAGs are in `dags/` and are connected in this order:

1. `food_waste_producer_pipeline` runs first (`@once`). It checks PostgreSQL, runs the data preparation notebooks, creates the food waste database objects, publishes records to Kafka, runs the Spark processing job, then triggers the consumer DAG.
2. `food_waste_consumer_pipeline` consumes the Kafka output and verifies that Silver, Gold, and Dashboard tables exist in the `analytics` schema. It then triggers the prediction DAG.
3. `food_waste_prediction_pipeline` runs the food loss prediction and evaluation notebooks.

DAGs are paused when created. Unpause `food_waste_producer_pipeline` in Airflow to start the main pipeline. The producer DAG triggers the consumer, and the consumer triggers prediction after verification succeeds.

## Start the stack

Requirements: Docker Desktop with Docker Compose, at least 4 GB of memory available to Docker, and the project `.env` file. Copy `.env.example` to `.env` if needed, then check that required environment variables are set. Do not commit secrets.

From the project root, initialize the Airflow services and start the stack:

```powershell
docker compose up airflow-init
docker compose up -d
```

The initialization command may take a few minutes the first time. Check startup with:

```powershell
docker compose ps
```

To follow service logs:

```powershell
docker compose logs -f airflow-apiserver airflow-scheduler
```

Run the pipeline from the Airflow UI at <http://localhost:8080>. The default local Airflow login configured by this Compose file is `airflow` / `airflow`; change it for any shared or deployed environment. Find `food_waste_producer_pipeline`, unpause it, and trigger it if it does not start automatically.

The producer DAG executes notebooks from `notebooks/`, calls the Kafka producer, and runs Spark using the Docker socket. The prediction DAG also executes notebooks. Keep Docker available while these tasks run.

## Service addresses and ports

| Service | Local address / port | Use |
| --- | --- | --- |
| Airflow | <http://localhost:8080> | Monitor DAGs and task runs |
| Superset | <http://localhost:8088> | Import and view dashboards |
| PostgreSQL | `localhost:5432` | Database access from host tools |
| CloudBeaver | <http://localhost:8978> | Browser-based database client |
| Kafka UI | <http://localhost:8083> | Inspect Kafka topics and messages |
| Spark master UI | <http://localhost:8081> | Spark application and worker status |
| Spark worker UI | <http://localhost:8082> | Worker status |
| Kafka host listener | `localhost:29092` | Kafka access from host applications |

These are the host ports mapped in `docker-compose.yaml`. Between containers, use the Compose service names (for example, `postgres:5432` and `kafka:9092`) instead of `localhost`.

## Connect Superset to the analytics database

Wait for the producer and consumer DAGs to finish successfully so that the analytics tables are available. In Superset, add a PostgreSQL database connection using:

- **SQLAlchemy URI:** `postgresql+psycopg2://airflow:airflow@postgres:5432/food_waste_db`
- **Host:** `postgres`
- **Port:** `5432`
- **Database:** `food_waste_db`
- **Username / password:** `airflow` / `airflow` (the local Compose defaults)
- **Schema:** `analytics`

Use the `postgres` hostname because Superset runs in the Compose network. `localhost:5432` is for connections from your host machine, not from the Superset container. Replace default credentials before using this stack beyond local development.

After saving the database connection, go to **SQL > SQL Lab**, select the new database, and check that tables in the `analytics` schema are visible. Register the needed tables as Superset datasets before exploring or editing charts.

## Import the dashboard bundle

The dashboard export is `visualization/food_waste_dashboard_bundle.zip`.

1. Open <http://localhost:8088> and sign in to Superset. On a fresh local installation, the default login is commonly `admin` / `admin`; if that does not work, create or reset the Superset administrator in the running container.
2. Open **Dashboards** and choose **Import dashboards** (in some Superset versions this is under **Settings > Import dashboards**).
3. Select `visualization/food_waste_dashboard_bundle.zip` and confirm the import.
4. If prompted, map the imported database to the PostgreSQL connection created above. Confirm dataset mappings refer to the `analytics` schema.
5. Open the imported dashboards and use **Edit dashboard** if you need to adjust chart layout or filters.

Dashboard import requires the source datasets and database connection to exist. Run the Airflow data pipeline first if the bundle imports but charts show missing datasets or no data.

## Stop the stack

```powershell
docker compose down
```

This stops and removes the Compose containers while retaining named volumes such as the PostgreSQL data and Superset metadata. To remove the stored database, Kafka, CloudBeaver, and Superset data as well, `docker compose down -v` deletes those volumes.

## Project directories

- `dags/` — Airflow producer, consumer, and prediction workflows.
- `kafka/` — Kafka producer and consumer code.
- `spark/jobs/` — Spark processing jobs.
- `db/` — Database setup, models, and SQL queries.
- `notebooks/` — Data preparation, analysis, and prediction notebooks.
- `visualization/` — Superset dashboard export bundle.
- `docker-compose.yaml` — Local development service configuration.

## Team

- Malak Hassan — Team Leader
- Loay
- Abeer
- Athar
- Yara

