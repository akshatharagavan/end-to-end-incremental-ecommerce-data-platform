import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

PROJECT_ROOT = os.path.dirname(
    os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))
    )
)

load_dotenv(os.path.join(PROJECT_ROOT, ".env"))


def get_mysql_engine(database_name):
    host = os.getenv("MYSQL_HOST")
    port = os.getenv("MYSQL_PORT", "3306")
    user = os.getenv("MYSQL_USER")
    password = os.getenv("MYSQL_PASSWORD")

    connection_url = (
        f"mysql+pymysql://{user}:{password}"
        f"@{host}:{port}/{database_name}"
        f"?charset=utf8mb4"
    )

    return create_engine(
        connection_url,
        pool_pre_ping=True,
    )


if __name__ == "__main__":
    engine = get_mysql_engine("olist_source")

    with engine.connect() as connection:
        result = connection.execute(
            text("SELECT VERSION()")
        )
        print("MySQL connection successful!")
        print("MySQL version:", result.scalar())