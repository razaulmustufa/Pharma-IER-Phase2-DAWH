"""Phase 2 Airflow-controlled refresh: generation, watcher, HTTP ingestion, analytics."""
import pendulum
import sys
from pathlib import Path
from datetime import timedelta
from airflow.sdk import dag, task, get_current_context, Param
DAGS_ROOT = str(Path(__file__).resolve().parent.parent)
if DAGS_ROOT not in sys.path:
    sys.path.insert(0, DAGS_ROOT)
from phase2_ier.ier_generate_refresh import generate
from phase2_ier.ier_file_watcher import DATA, BATCHES, wait_for_batch
from phase2_ier.ier_ingestion_api import serve_ingestion, execute_analytics

@dag(dag_id="ier_phase2_refresh", start_date=pendulum.datetime(2026,1,1,tz="UTC"),
     schedule=None, catchup=False, max_active_runs=1, is_paused_upon_creation=True,
     params={"batch": Param(1, type="integer", enum=[1,2], description="1 = January 2026; 2 = February 2026")},
     tags=["DAWH","IER","Phase2","Refresh"])
def ier_refresh():
    @task
    def generate_batch():
        batch = int(get_current_context()["params"]["batch"])
        generate(DATA, BATCHES, batch)
        return batch

    @task
    def watch_for_ready(batch):
        return wait_for_batch(batch)

    @task(execution_timeout=timedelta(minutes=20))
    def ingest_via_api(checked):
        return serve_ingestion(checked, get_current_context()["run_id"])

    @task
    def refresh_analytics(result):
        print("Committed batch:", result)
        execute_analytics(get_current_context()["run_id"])

    refresh_analytics(ingest_via_api(watch_for_ready(generate_batch())))

ier_refresh()
