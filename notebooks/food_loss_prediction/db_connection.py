
import pandas as pd
from sqlalchemy import create_engine, text

DATABASE_URL = "postgresql+psycopg://airflow:airflow@localhost:5432/food_waste_db"
engine = create_engine(DATABASE_URL)

def test_connection():
    try:
        with engine.connect() as connection:
            result = connection.execute(
                text("SELECT current_database(), current_schema()")
            )
            print("Database connection successful!")
            print("Database:", result.fetchone())
    except Exception as error:
        print("Database connection failed!")
        print(error)


def load_table(table_name):
    allowed_tables = {
        "global_food_loss_prediction",
        "country_food_loss_prediction",
        "country_commodity_food_loss_prediction",
        "global_evaluation",
        "country_evaluation",
        "country_commodity_evaluation"
    }

    if table_name not in allowed_tables:
        raise ValueError(f"Table not allowed: {table_name}")

    query = f'SELECT * FROM analytics."{table_name}"'
    return pd.read_sql(query, engine)


def save_table(df, table_name):
    allowed_tables = {
        "global_evaluation",
        "country_evaluation",
        "country_commodity_evaluation"
    }

    if table_name not in allowed_tables:
        raise ValueError(f"Table not allowed: {table_name}")

    df.to_sql(
        name=table_name,
        con=engine,
        schema="analytics",
        if_exists="append",
        index=False
    )

    print(f"Data saved successfully to analytics.{table_name}")


def close_connection():
    engine.dispose()
    print("Database connection closed.")
