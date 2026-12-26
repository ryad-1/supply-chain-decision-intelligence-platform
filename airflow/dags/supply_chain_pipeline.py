from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup


ROOT = "/home/jovyan/work"

SPARK_COMMAND = (
    "docker exec supply-chain-spark flock -w 900 /tmp/supply-chain.lock spark-submit "
    f"--properties-file {ROOT}/config/spark/spark-defaults.conf"
)

DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=45),
}


def spark_task(task_id, script, arguments=""):

    return BashOperator(
        task_id=task_id,
        bash_command=(
            f"{SPARK_COMMAND} "
            f"{ROOT}/{script} {arguments}"
        )
    )


with DAG(
    dag_id="supply_chain_decision_intelligence",
    description="End-to-end Lambda Lakehouse",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["supply-chain", "spark", "delta", "lambda", "mlflow"]
) as dag:

    start = EmptyOperator(task_id="start")

    check_services = BashOperator(
        task_id="check_services",
        bash_command="""
        set -e

        for service in kafka spark mlflow postgres; do
            running=$(docker inspect \
                -f '{% raw %}{{.State.Running}}{% endraw %}' \
                "supply-chain-$service")

            if [ "$running" != "true" ]; then
                echo "Service $service is not running"
                exit 1
            fi

            echo "Service $service is running"
        done

        docker exec supply-chain-spark \
            test -d /home/jovyan/work/data/landing/batch
        """
    )

    with TaskGroup("batch_layer") as batch_layer:

        bronze_batch = spark_task(
            "bronze_batch",
            "src/processing/bronze/bronze_batch.py"
        )

        silver_batch = spark_task(
            "silver_batch",
            "src/processing/silver/silver_batch.py"
        )

        gold_batch = spark_task(
            "gold_batch",
            "src/processing/gold/gold_batch.py"
        )

        bronze_batch >> silver_batch >> gold_batch

    with TaskGroup("speed_layer") as speed_layer:

        bronze_streaming = spark_task(
            "bronze_streaming",
            "src/processing/bronze/bronze_streaming.py",
            "--mode available-now"
        )

        silver_streaming = spark_task(
            "silver_streaming",
            "src/processing/silver/silver_streaming.py",
            "--mode available-now"
        )

        anomaly_detection = spark_task(
            "anomaly_detection",
            "src/intelligence/anomaly_detection/anomaly_detection.py",
            "--mode available-now"
        )

        bronze_streaming >> silver_streaming >> anomaly_detection

    reconciliation = spark_task(
        "lambda_reconciliation",
        "src/processing/gold/gold_reconciliation.py"
    )

    olap = spark_task(
        "gold_olap",
        "src/processing/gold/gold_olap.py"
    )

    with TaskGroup("machine_learning") as machine_learning:

        features = spark_task(
            "build_delivery_features",
            "src/ml/features/build_delivery_features.py"
        )

        classification = spark_task(
            "train_delay_classifier",
            "src/ml/classification/train_delay_classifier.py"
        )

        regression = spark_task(
            "train_delivery_regressor",
            "src/ml/regression/train_delivery_regressor.py"
        )

        forecasting = spark_task(
            "demand_forecasting",
            "src/ml/forecasting/demand_forecasting.py"
        )

        features >> classification >> regression >> forecasting

    with TaskGroup("business_analytics") as business_analytics:

        seller_scoring = spark_task(
            "seller_scoring",
            "src/analytics/seller_scoring/seller_scoring.py"
        )

        geospatial = spark_task(
            "geospatial_analysis",
            "src/analytics/geospatial/geospatial_analysis.py"
        )

        seller_scoring >> geospatial

    recommendations = spark_task(
        "recommendation_engine",
        "src/intelligence/recommendations/recommendation_engine.py"
    )

    with TaskGroup("quality_checks") as quality_checks:

        test_gold = spark_task(
            "test_gold_batch",
            "tests/integration/test_gold_batch.py"
        )

        test_olap = spark_task(
            "test_gold_olap",
            "tests/integration/test_gold_olap.py"
        )

        test_analytics = spark_task(
            "test_seller_geospatial",
            "tests/integration/test_seller_geospatial.py"
        )

        test_intelligence = spark_task(
            "test_decision_intelligence",
            "tests/integration/test_decision_intelligence.py"
        )

        test_gold >> test_olap >> test_analytics >> test_intelligence

    publish_gold = spark_task(
        task_id="publish_gold",
        script="src/serving/publish_gold.py",
    )

    end = EmptyOperator(task_id="end")

    start >> check_services

    check_services >> [batch_layer, speed_layer]

    [batch_layer, speed_layer] >> reconciliation

    reconciliation >> olap

    olap >> [machine_learning, business_analytics]

    [machine_learning, business_analytics] >> recommendations

    recommendations >> quality_checks >> publish_gold >> end


with DAG(
    dag_id="supply_chain_speed",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["supply-chain", "streaming"],
) as speed_dag:
    # One scheduler with SequentialExecutor. Skip ticks during a full refresh.
    from airflow.operators.python import ShortCircuitOperator
    from airflow.models import DagRun

    def batch_idle():
        return not DagRun.find(dag_id=dag.dag_id, state="running")

    gate = ShortCircuitOperator(task_id="batch_idle", python_callable=batch_idle)
    previous = gate
    for name, path, args in [
        ("bronze", "processing/bronze/bronze_streaming", "--mode available-now"),
        ("silver", "processing/silver/silver_streaming", "--mode available-now"),
        ("detect", "intelligence/anomaly_detection/anomaly_detection", "--mode available-now"),
        ("reconcile", "processing/gold/gold_reconciliation", "--speed"),
        ("recommend", "intelligence/recommendations/recommendation_engine", ""),
        ("publish", "serving/publish_gold", "--speed"),
    ]:
        task = spark_task(name, f"src/{path}.py", args)
        previous >> task
        previous = task
