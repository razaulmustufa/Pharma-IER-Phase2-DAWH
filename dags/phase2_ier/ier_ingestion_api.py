"""Loopback HTTP ingestion API and atomic incremental warehouse loading."""
import csv
import json
import os
import time
import threading
from pathlib import Path
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from phase2_ier.ier_file_watcher import ROOT, BATCHES, check_batch
from phase2_ier.ier_generate_refresh import NAMES

def connect(database="ier_phase2"):
    import psycopg2
    return psycopg2.connect(host=os.getenv("IER_DB_HOST", "postgres"),
        port=int(os.getenv("IER_DB_PORT", "5432")), dbname=database,
        user=os.getenv("IER_DB_USER", "airflow"),
        password=os.environ["IER_DB_PASSWORD"], connect_timeout=15)

def read_text(name):
    return (ROOT / name).read_text(encoding="utf-8")

FACTS = ("fact_manufacturing", "fact_delivery", "fact_inventory_snapshot")
BASE = (561, 999, 112184)

def fact_counts(cur):
    cur.execute("SELECT " + ",".join(f"(SELECT count(*) FROM mart.{t})" for t in FACTS))
    return tuple(cur.fetchone())

def phase1_keys(cur):
    from psycopg2.extras import execute_values
    with closing(connect("sdi_phase1")) as src:
        src.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with src, src.cursor() as c:
            c.execute("SELECT medicine_key,medicine_id FROM mart.dim_medicine")
            medicine = c.fetchall()
            c.execute("SELECT location_key,natural_location_key,city,state,country_code FROM mart.dim_location")
            location = c.fetchall()
    cur.execute("CREATE TEMP TABLE phase1_medicine(medicine_key integer PRIMARY KEY,medicine_id text UNIQUE) ON COMMIT DROP")
    cur.execute("CREATE TEMP TABLE phase1_location(location_key integer PRIMARY KEY,natural_location_key text UNIQUE,city text,state text,country_code text) ON COMMIT DROP")
    execute_values(cur,"INSERT INTO phase1_medicine VALUES %s",medicine)
    execute_values(cur,"INSERT INTO phase1_location VALUES %s",location)

def stage_file(con, cur, filename, folder, expected, run_id, batch):
    from psycopg2 import sql
    cfg = json.loads(read_text("ier_sources.json"))[filename]
    table = sql.Identifier("staging", cfg["table"])
    cols, pk = cfg["columns"], cfg["pk"]
    fields = sql.SQL(", ").join(map(sql.Identifier, cols))
    keys = sql.SQL(", ").join(map(sql.Identifier, pk))
    start = time.perf_counter()
    path = folder / filename
    with path.open(encoding="utf-8-sig", newline="") as f:
        if next(csv.reader(f)) != cols:
            raise ValueError("Source header mismatch: " + filename)
    cur.execute(sql.SQL("CREATE TEMP TABLE incoming (LIKE {}) ON COMMIT DROP").format(table))
    with path.open(encoding="utf-8-sig", newline="") as f:
        cur.copy_expert(sql.SQL("COPY incoming ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(fields).as_string(con), f)
    cur.execute("SELECT count(*) FROM incoming")
    scanned = cur.fetchone()[0]
    if scanned != expected:
        raise ValueError("Unexpected row count: " + filename)
    blank = sql.SQL(" OR ").join(sql.SQL("NULLIF(BTRIM({}), '') IS NULL").format(sql.Identifier(k)) for k in pk)
    cur.execute(sql.SQL("SELECT 1 FROM incoming WHERE {} LIMIT 1").format(blank))
    if cur.fetchone():
        raise ValueError("Blank primary key: " + filename)
    cur.execute(sql.SQL("SELECT 1 FROM incoming GROUP BY {} HAVING count(*) > 1 LIMIT 1").format(keys))
    if cur.fetchone():
        raise ValueError("Duplicate primary key: " + filename)
    join = sql.SQL(" AND ").join(sql.SQL("i.{}=t.{}").format(sql.Identifier(k),sql.Identifier(k)) for k in pk)
    cur.execute(sql.SQL("SELECT 1 FROM incoming i JOIN {} t ON {} LIMIT 1").format(table,join))
    if cur.fetchone():
        raise ValueError("Existing staging key found in uncommitted batch: " + filename)
    cur.execute(sql.SQL("INSERT INTO {} ({}) SELECT {} FROM incoming").format(table, fields, fields))
    inserted = cur.rowcount
    if inserted != expected:
        raise ValueError("Insert count mismatch: " + filename)
    cur.execute("DROP TABLE incoming")
    cur.execute("INSERT INTO ops.batch_load_log(run_id,source_name,elapsed_seconds,scanned_rows,newly_inserted_rows,rejected_rows,status) VALUES (%s,%s,%s,%s,%s,0,'success')",
        (run_id, f"R{batch}/{filename}",time.perf_counter()-start,scanned,inserted))
    print(f"R{batch}/{filename}: {inserted} rows staged (transaction pending)")

def ingest(batch, expected_hash, run_id):
    started = time.perf_counter()
    current_file = f"R{batch}/transaction"
    try:
        checked = check_batch(batch)
        if checked["manifest_hash"] != expected_hash:
            raise ValueError("Manifest changed after watcher validation")
        folder = BATCHES / f"R{batch}"
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        delta = tuple(checked["counts"][name] for name in NAMES[1:])
        with closing(connect()) as con:
            with con, con.cursor() as cur:
                cur.execute("SELECT current_database()")
                if cur.fetchone()[0] != "ier_phase2":
                    raise RuntimeError("Wrong destination")
                # Serialize refresh transactions and prevent overlapping staging writes.
                cur.execute("SELECT pg_advisory_xact_lock(20261208, 2)")
                cur.execute("LOCK TABLE staging.master_data, staging.manufacturing, staging.manufacturer_delivery, staging.warehouse IN SHARE ROW EXCLUSIVE MODE")
                cur.execute("SELECT batch_id,manifest_hash,manufacturing_rows,delivery_rows,snapshot_rows,status FROM ops.refresh_log WHERE batch_id IN ('R1','R2')")
                history = {r[0]: r[1:] for r in cur.fetchall()}
                for k, v in history.items():
                    if v[4] != "success" or any(n is None for n in v[1:4]):
                        raise ValueError("Unexpected existing refresh audit state: " + k)
                if "R2" in history and "R1" not in history:
                    raise ValueError("Refresh ledger out of order")
                before = fact_counts(cur)
                expected_before = tuple(BASE[i]+sum(v[1+i] for v in history.values()) for i in range(3))
                if before != expected_before:
                    raise ValueError(f"Fact counts disagree with ledger: {before} != {expected_before}")
                if f"R{batch}" in history:
                    entry = history[f"R{batch}"]
                    if entry[0] != expected_hash or tuple(entry[1:4]) != delta:
                        raise ValueError("Conflicting replay")
                    return {"status":"already_loaded", "batch":batch,"facts":before,"added":[0,0,0]}
                if batch == 2 and ("R1" not in history or history["R1"][0] != manifest["previous_manifest_sha256"]):
                    raise ValueError("R1 must be successfully committed before R2")
                if batch == 1 and history:
                    raise ValueError("Unexpected refresh history")
                for name, count in zip(NAMES[1:], delta):
                    current_file = f"R{batch}/{name}"
                    stage_file(con, cur, name, folder, count, run_id, batch)
                current_file = f"R{batch}/transform"
                phase1_keys(cur)
                cur.execute(read_text("ier_phase2_transform.sql"))
                after = fact_counts(cur)
                expected_after = tuple(a+b for a,b in zip(before, delta))
                if after != expected_after:
                    raise ValueError(f"Fact count mismatch: {after} != {expected_after}")
                cur.execute("INSERT INTO ops.refresh_log(batch_id,period_start,period_end,manifest_hash,manufacturing_rows,delivery_rows,snapshot_rows,status) VALUES (%s,%s,%s,%s,%s,%s,%s,'success')",
                    (f"R{batch}",manifest["period_start"],manifest["period_end"],expected_hash,*delta))
            # Commit occurred on successful exit from transaction context.
        return {"status":"loaded","batch":batch,"facts":after,"added":delta}
    except Exception as exc:
        # Error record is separate; the failed data transaction is rolled back.
        try:
            with closing(connect()) as logcon:
                with logcon, logcon.cursor() as cur:
                    cur.execute("INSERT INTO ops.batch_load_log(run_id,source_name,elapsed_seconds,scanned_rows,newly_inserted_rows,rejected_rows,status,error_message) VALUES (%s,%s,%s,0,0,0,'failed',%s)",
                        (run_id,current_file,time.perf_counter()-started,str(exc)[:2000]))
        except Exception as logexc:
            print("Could not write failure audit:", str(logexc))
        raise

def serve_ingestion(checked, run_id):
    """Start a one-request loopback API in the Airflow worker, POST, then close."""
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            status = 200
            try:
                if self.path != "/ingest":
                    self.send_error(404)
                    return
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("Invalid request length")
                payload = json.loads(self.rfile.read(size))
                if payload != checked:
                    raise ValueError("Unexpected request payload")
                result = ingest(payload["batch"],payload["manifest_hash"],run_id)
            except Exception as exc:
                status = 500
                result = {"status":"failed","error":str(exc)[:2000]}
            content = json.dumps(result).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(content)))
            self.end_headers()
            self.wfile.write(content)
    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.timeout = 10
        thread = threading.Thread(target=server.handle_request)
        thread.start()
        try:
            req = Request(f"http://127.0.0.1:{server.server_port}/ingest",
                          data=json.dumps(checked).encode(), headers={"Content-Type":"application/json"},method="POST")
            try:
                with urlopen(req,timeout=600) as response:
                    result = json.load(response)
            except HTTPError as exc:
                raise RuntimeError(exc.read().decode()) from exc
            print("Ingestion API response:",json.dumps(result))
            return result
        finally:
            thread.join()

def execute_analytics(run_id):
    failures = []
    for name, query in json.loads(read_text("ier_queries.json")).items():
        start = time.perf_counter()
        try:
            with closing(connect()) as con:
                with con, con.cursor() as cur:
                    cur.execute(query)
                    rows = len(cur.fetchall())
                    ms = (time.perf_counter()-start)*1000
                    cur.execute("INSERT INTO ops.query_log(run_id,query_name,duration_ms,result_rows,status) VALUES (%s,%s,%s,%s,'success')",
                                (run_id,name,ms,rows))
            print(name, rows, round(ms,2), "ms")
        except Exception as exc:
            failures.append(name)
            with closing(connect()) as con:
                with con, con.cursor() as cur:
                    cur.execute("INSERT INTO ops.query_log(run_id,query_name,duration_ms,status,error_message) VALUES (%s,%s,%s,'failed',%s)",
                                (run_id,name,(time.perf_counter()-start)*1000,str(exc)[:2000]))
    if failures:
        raise RuntimeError("Analytical queries failed: " + ", ".join(failures))
