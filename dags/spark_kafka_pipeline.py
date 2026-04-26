from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "abdo",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="spark_kafka_parallel_pipeline",
    default_args=default_args,
    description="Check/create Kafka topic then run Spark and Kafka producer in parallel",
    start_date=datetime(2026, 4, 18),
    schedule_interval=None,
    catchup=False,
    tags=["spark", "kafka", "streaming"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_create_topic = BashOperator(
        task_id="check_create_topic",
        bash_command="""
        docker exec kafka bash -lc '
        kafka-topics --bootstrap-server kafka:9092 --list | grep -w user_activity \
        || kafka-topics --create \
            --topic user_activity \
            --bootstrap-server kafka:9092 \
            --partitions 1 \
            --replication-factor 1
        '
        """,
    )

    run_spark_streaming = BashOperator(
        task_id="run_spark_streaming",
        bash_command="""
        docker exec spark-master bash -lc '
        rm -rf /tmp/spark_checkpoints /tmp/stream_output && \
        mkdir -p /tmp/.ivy2/cache /tmp/.ivy2/jars /tmp/spark_checkpoints /tmp/stream_output && \
        chmod -R 777 /tmp/.ivy2 /tmp/spark_checkpoints /tmp/stream_output && \
        /opt/spark/bin/spark-submit \
          --master spark://spark-master:7077 \
          --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.4 \
          --conf spark.jars.ivy=/tmp/.ivy2 \
          /opt/spark/scripts/spark_streaming1.py
        '
        """,
    )

    run_kafka_producer = BashOperator(
        task_id="run_kafka_producer",
        bash_command="""
        docker exec kafka-producer bash -lc '
        python /app/kafka_producer1.py
        '
        """,
    )

    end = EmptyOperator(task_id="end")

    start >> check_create_topic >> [run_spark_streaming, run_kafka_producer] >> end