
from datetime import datetime

from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator


with DAG(
    dag_id="dataops_transactions_pipeline",
    description="Clean dirty store transactions using Spark and load them into PostgreSQL",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["dataops", "spark", "rustfs", "postgres"],
) as dag:

    run_spark_cleaning = SSHOperator(
        task_id="run_spark_cleaning",
        ssh_conn_id="spark_ssh",
        command="""
            set -e

            REPO_DIR="/home/ssh_train/savas-airflow-git-sync"

            # Clone repository if it does not exist.
            if [ ! -d "$REPO_DIR/.git" ]; then
                git clone -b main \
                    https://github.com/savasyigit/savas-airflow-git-sync.git \
                    "$REPO_DIR"
            else
                # Update repository from GitHub main branch.
                cd "$REPO_DIR"
                git fetch origin main
                git reset --hard origin/main
            fi

            # Run Spark application.
            cd "$REPO_DIR"

            spark-submit src/clean_transactions.py
        """,
        cmd_timeout=3600,
        conn_timeout=30,
    )
