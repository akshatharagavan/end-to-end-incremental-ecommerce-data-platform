import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]

ENV_FILE = PROJECT_ROOT / ".env"

DBT_EXE = (
    PROJECT_ROOT
    / ".venv_dbt"
    / "Scripts"
    / "dbt.exe"
)

DBT_PROJECT = (
    PROJECT_ROOT
    / "dbt"
    / "olist_analytics"
)

PROFILE_DIR = Path.home() / ".dbt"


def main():

    print("=" * 60)
    print("AIRFLOW - DBT EXECUTION")
    print("=" * 60)

    if not ENV_FILE.is_file():
        raise FileNotFoundError(".env file not found.")

    if not DBT_EXE.is_file():
        raise FileNotFoundError("dbt executable not found.")

    if not DBT_PROJECT.is_dir():
        raise FileNotFoundError("dbt project directory not found.")

    load_dotenv(ENV_FILE, override=False)

    mysql_password = os.environ.get("MYSQL_PASSWORD")

    if not mysql_password:
        raise RuntimeError(
            "MYSQL_PASSWORD is missing from the environment."
        )

    environment = os.environ.copy()

    environment["DBT_MYSQL_PASSWORD"] = mysql_password

    command = [
        str(DBT_EXE),
        "build",
        "--project-dir",
        str(DBT_PROJECT),
        "--profiles-dir",
        str(PROFILE_DIR),
    ]

    print("Running dbt build...")
    print("Password is loaded securely and will not be printed.")

    result = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        env=environment,
        check=False,
    )

    if result.returncode != 0:
        print("dbt build failed.")
        return result.returncode

    print("dbt build completed successfully.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
