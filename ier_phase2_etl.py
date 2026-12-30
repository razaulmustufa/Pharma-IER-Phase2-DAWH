# Phase 2 baseline / append-only ETL using the finalized DWH workbook schema.
import csv
import json
import os
import time
from pathlib import Path
import pendulum
from airflow.sdk import dag, task, get_current_context

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "ier_data"

def connect(database="ier_phase2"):
    import psycopg2
    return psycopg2.connect(
        host=os.getenv("IER_DB_HOST", "postgres"),
        port=int(os.getenv("IER_DB_PORT", "5432")),
        dbname=database,
        user=os.getenv("IER_DB_USER", "airflow"),
        password=os.environ["IER_DB_PASSWORD"],
        connect_timeout=15,
    )

def run_id():
    return get_current_context()["run_id"]

def read_text(name):
    return (ROOT / name).read_text(encoding="utf-8")

def stage(filename):
    from psycopg2 import sql
    start = time.perf_counter()
    scanned = 0
    cfg = json.loads(read_text("ier_sources.json"))[filename]
    table = sql.Identifier("staging", cfg["table"])
    pk = cfg["pk"]
    cols = cfg["columns"]
    fields = sql.SQL(", ").join(map(sql.Identifier, cols))
    keys = sql.SQL(", ").join(map(sql.Identifier, pk))
    path = DATA / filename
    try:
        with path.open(encoding="utf-8-sig", newline="") as f:
            actual = next(csv.reader(f))
        if actual != cols:
            raise ValueError(f"{filename}: source header differs from DWH workbook")
        with connect() as con, con.cursor() as cur:
            cur.execute(sql.SQL("CREATE TEMP TABLE incoming (LIKE {}) ON COMMIT DROP").format(table))
            with path.open(encoding="utf-8-sig", newline="") as f:
                cur.copy_expert(sql.SQL("COPY incoming ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(fields).as_string(con), f)
            cur.execute("SELECT count(*) FROM incoming")
            scanned = cur.fetchone()[0]
            if scanned == 0:
                raise ValueError("Empty source")
            blank = sql.SQL(" OR ").join(sql.SQL("NULLIF(BTRIM({}), '') IS NULL").format(sql.Identifier(k)) for k in pk)
            cur.execute(sql.SQL("SELECT count(*) FROM incoming WHERE {}").format(blank))
            if cur.fetchone()[0]:
                raise ValueError("Blank primary key")
            cur.execute(sql.SQL("SELECT 1 FROM incoming GROUP BY {} HAVING count(*) > 1 LIMIT 1").format(keys))
            if cur.fetchone():
                raise ValueError("Duplicate primary key in input")
            join = sql.SQL(" AND ").join(sql.SQL("i.{}=t.{}").format(sql.Identifier(k),sql.Identifier(k)) for k in pk)
            # Historical rows must not silently change.
            cur.execute(sql.SQL("SELECT 1 FROM incoming i JOIN {} t ON {} WHERE to_jsonb(i) IS DISTINCT FROM to_jsonb(t) LIMIT 1").format(table,join))
            if cur.fetchone():
                raise ValueError("Existing primary key has changed payload; review before loading")
            cur.execute(sql.SQL("INSERT INTO {} ({}) SELECT {} FROM incoming WHERE TRUE ON CONFLICT ({}) DO NOTHING").format(table,fields,fields,keys))
            added = cur.rowcount
            cur.execute("INSERT INTO ops.batch_load_log(run_id,source_name,elapsed_seconds,scanned_rows,newly_inserted_rows,rejected_rows,status) VALUES (%s,%s,%s,%s,%s,0,'success')",
                (run_id(),filename,time.perf_counter()-start,scanned,added))
        print(f"{filename}: scanned={scanned} inserted={added}")
    except Exception as exc:
        with connect() as con, con.cursor() as cur:
            cur.execute("INSERT INTO ops.batch_load_log(run_id,source_name,elapsed_seconds,scanned_rows,newly_inserted_rows,rejected_rows,status,error_message) VALUES (%s,%s,%s,%s,0,0,'failed',%s)",
                (run_id(),filename,time.perf_counter()-start,scanned,str(exc)[:2000]))
        raise

@dag(dag_id="ier_phase2_etl", start_date=pendulum.datetime(2026,1,1,tz="UTC"),
     schedule=None, catchup=False, max_active_runs=1, tags=["DAWH","IER","Phase2"])
def ier_phase2_etl():
    @task
    def initialize_schema():
        with connect() as con, con.cursor() as cur:
            cur.execute("SELECT current_database()")
            if cur.fetchone()[0] != "ier_phase2":
                raise RuntimeError("Incorrect destination database")
            cur.execute(read_text("ier_phase2_schema.sql"))
    @task
    def stage_master():
        stage("01_master_data.csv")
    @task
    def stage_manufacturing():
        stage("02_manufacturing_data.csv")
    @task
    def stage_delivery():
        stage("03_manufacturer_delivery_data.csv")
    @task
    def stage_warehouse():
        stage("04_warehouse_data.csv")
    @task
    def load_dimensions_and_facts():
        from psycopg2.extras import execute_values
        # Read-only transaction against Phase 1.
        with connect("sdi_phase1") as src:
            src.set_session(readonly=True, isolation_level="REPEATABLE READ")
            with src.cursor() as cur:
                cur.execute("SELECT medicine_key,medicine_id FROM mart.dim_medicine")
                medicine = cur.fetchall()
                cur.execute("SELECT location_key,natural_location_key,city,state,country_code FROM mart.dim_location")
                location = cur.fetchall()
        with connect() as con, con.cursor() as cur:
            cur.execute("CREATE TEMP TABLE phase1_medicine(medicine_key integer PRIMARY KEY,medicine_id text UNIQUE) ON COMMIT DROP")
            cur.execute("CREATE TEMP TABLE phase1_location(location_key integer PRIMARY KEY,natural_location_key text UNIQUE,city text,state text,country_code text) ON COMMIT DROP")
            execute_values(cur,"INSERT INTO phase1_medicine VALUES %s",medicine)
            execute_values(cur,"INSERT INTO phase1_location VALUES %s",location)
            cur.execute(read_text("ier_phase2_transform.sql"))
            cur.execute("SELECT (SELECT count(*) FROM mart.fact_manufacturing),(SELECT count(*) FROM mart.fact_delivery),(SELECT count(*) FROM mart.fact_inventory_snapshot)")
            print("Manufacturing / delivery / inventory:",cur.fetchone())
    @task
    def execute_analytics():
        failures = []
        for name,query in json.loads(read_text("ier_queries.json")).items():
            start = time.perf_counter()
            try:
                with connect() as con, con.cursor() as cur:
                    cur.execute(query)
                    rows = len(cur.fetchall())
                    ms = (time.perf_counter()-start)*1000
                    cur.execute("INSERT INTO ops.query_log(run_id,query_name,duration_ms,result_rows,status) VALUES (%s,%s,%s,%s,'success')",(run_id(),name,ms,rows))
                print(name, rows, round(ms,2))
            except Exception as exc:
                failures.append(name)
                with connect() as con, con.cursor() as cur:
                    cur.execute("INSERT INTO ops.query_log(run_id,query_name,duration_ms,status,error_message) VALUES (%s,%s,%s,'failed',%s)",(run_id(),name,(time.perf_counter()-start)*1000,str(exc)[:2000]))
        if failures:
            raise RuntimeError("Analytical queries failed: "+", ".join(failures))
    init = initialize_schema()
    stages = [stage_master(),stage_manufacturing(),stage_delivery(),stage_warehouse()]
    load = load_dimensions_and_facts()
    init >> stages >> load >> execute_analytics()

ier_phase2_etl()
