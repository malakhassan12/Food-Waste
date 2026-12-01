from datetime import datetime

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

PROJECT = "/opt/airflow/project"
NOTEBOOKS = f"{PROJECT}/notebooks/food_loss_prediction"
POSTGRES_CONN_ID = "food_waste_postgres"

PREDICTION_NOTEBOOKS = (
    "01_data_exploration.ipynb",
    "02_data_preprocessing.ipynb",
    "03_global_food_loss_regression.ipynb",
    "04_country_food_loss_regression.ipynb",
    "05_country_commodity_regression.ipynb",
    "06_model_evaluation.ipynb",
    "07_predictions.ipynb",
)


def check_postgres_connection():
    PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_first("SELECT 1;")
    print("PostgreSQL connection successful.")


with DAG(
    dag_id="food_waste_prediction_pipeline",
    description="Run the complete food loss modeling and prediction workflow.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["food_waste", "prediction"],
) as dag:
    check_connection = PythonOperator(
        task_id="check_postgres_connection",
        python_callable=check_postgres_connection,
    )

    run_prediction_notebooks = BashOperator(
        task_id="run_food_loss_prediction_notebooks",
        bash_command=f"""
        set -e
        cd {NOTEBOOKS}
        export PYTHONPATH={PROJECT}:$PYTHONPATH
        for notebook in {' '.join(PREDICTION_NOTEBOOKS)}; do
          jupyter nbconvert --to notebook --execute --stdout \\
            --ExecutePreprocessor.timeout=-1 "$notebook" > /dev/null
        done
        """,
        env={
            "PREDICTION_COUNTRY": "{{ var.value.get('prediction_country', '') }}",
            "PREDICTION_COMMODITY": "{{ var.value.get('prediction_commodity', '') }}",
            "PREDICTION_YEAR": "{{ var.value.get('prediction_year', '') }}",
        },
        append_env=True,
    )

    check_connection >> run_prediction_notebooks
