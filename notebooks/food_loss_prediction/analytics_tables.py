import pandas as pd
from db.config.connection import engine, test_connection


def save_food_loss_table(dataframe, table_name, replace_contents=True):
    """Create the table if needed and replace its rows with the latest output."""
    from sqlalchemy import text

    table_schemas = {
        "global_food_loss_prediction": (
            ["year", "avg_loss_percentage"],
            "year INTEGER NOT NULL, avg_loss_percentage DOUBLE PRECISION",
        ),
        "country_food_loss_prediction": (
            ["country", "year", "avg_loss_percentage"],
            "country TEXT NOT NULL, year INTEGER NOT NULL, avg_loss_percentage DOUBLE PRECISION",
        ),
        "country_commodity_food_loss_prediction": (
            ["country", "commodity", "year", "avg_loss_percentage"],
            "country TEXT NOT NULL, commodity TEXT NOT NULL, year INTEGER NOT NULL, avg_loss_percentage DOUBLE PRECISION",
        ),
        "global_evaluation": (
            ["model", "mae", "rmse", "r2"],
            "model TEXT NOT NULL, mae DOUBLE PRECISION, rmse DOUBLE PRECISION, r2 DOUBLE PRECISION",
        ),
        "country_evaluation": (
            ["country", "model", "mae", "rmse", "r2"],
            "country TEXT NOT NULL, model TEXT NOT NULL, mae DOUBLE PRECISION, rmse DOUBLE PRECISION, r2 DOUBLE PRECISION",
        ),
        "country_commodity_evaluation": (
            ["country", "commodity", "model", "mae", "rmse", "r2"],
            "country TEXT NOT NULL, commodity TEXT NOT NULL, model TEXT NOT NULL, mae DOUBLE PRECISION, rmse DOUBLE PRECISION, r2 DOUBLE PRECISION",
        ),
    }

    if table_name not in table_schemas:
        raise ValueError(f"Table not allowed: {table_name}")

    columns, column_ddl = table_schemas[table_name]
    missing = set(columns) - set(dataframe.columns)
    if missing:
        raise ValueError(f"Missing columns for {table_name}: {sorted(missing)}")

    output = dataframe[columns].copy()
    create_sql = (
        f'CREATE TABLE IF NOT EXISTS analytics."{table_name}" '
        f'({column_ddl})'
    )
    with engine.begin() as connection:
        connection.execute(text(create_sql))
        if replace_contents:
            connection.execute(
                text(f'DELETE FROM analytics."{table_name}"')
            )
        output.to_sql(
            name=table_name,
            con=connection,
            schema="analytics",
            if_exists="append",
            index=False,
        )
    print(f"Saved {len(output)} rows to analytics.{table_name}")


# Load Data from Analytics Tables
def load_table(table_name):
    allowed_tables = {
        "global_food_loss_prediction",
        "country_food_loss_prediction",
        "country_commodity_food_loss_prediction",
        "global_evaluation",
        "country_evaluation",
        "country_commodity_evaluation",
    }

    if table_name not in allowed_tables:
        raise ValueError(f"Table not allowed: {table_name}")

    query = f'SELECT * FROM analytics."{table_name}"'

    return pd.read_sql(query, engine)


# Close Database Connections
def close_connection():
    engine.dispose()
    print("Database connection closed.")
