# Local demo: Airflow 3.4.1 + Go/Java/TS task handlers + dbt via Cosmos.
COMPOSE := env_var_or_default("COMPOSE", "docker compose")
PSQL := COMPOSE + " exec -T warehouse psql -U wh -d warehouse -v ON_ERROR_STOP=1"
REPEATS := env_var_or_default("REPEATS", "3")
LANGS := env_var_or_default("LANGS", "python,go,java,ts")
TABLES := env_var_or_default("TABLES", "orders_1m,orders_10m")
XFORM_TABLES := env_var_or_default("XFORM_TABLES", "orders_1m_xform,orders_10m_xform")
XFORM_LANGS := env_var_or_default("XFORM_LANGS", "python,go,java,ts,postgres")
AIRFLOW_PORT := env_var_or_default("AIRFLOW_PORT", "18080")
# Not LANG: that is the shell's locale variable and is almost always already set.
INGEST_LANG := env_var_or_default("INGEST_LANG", env_var_or_default("INGEST_LANGUAGE", "auto"))
TABLE := env_var_or_default("TABLE", "orders_1m")

# List recipes
default:
    @just --list

# Build the Airflow image (Go/Java/TS bundles + dbt manifest)
build:
    {{COMPOSE}} build

# Start Postgres x2 + Airflow (api-server :AIRFLOW_PORT, scheduler, dag-processor)
up: build
    AIRFLOW_PORT={{AIRFLOW_PORT}} {{COMPOSE}} up -d --wait
    @echo "Airflow UI: http://localhost:{{AIRFLOW_PORT}}"

# Create src.orders_1m and src.orders_10m (deterministic; ~1 min for 10M)
seed:
    {{PSQL}} -v rows=1000000  -v tbl=orders_1m  -f /sql/seed.sql
    {{PSQL}} -v rows=10000000 -v tbl=orders_10m -f /sql/seed.sql

# Build transform-bench sources: clean copy + 1000 deterministic invalid rows
seed-transform: seed
    {{PSQL}} -v rows=1000000  -v tbl=orders_1m_xform  -v clean=orders_1m  -f /sql/seed_transform.sql
    {{PSQL}} -v rows=10000000 -v tbl=orders_10m_xform -v clean=orders_10m -f /sql/seed_transform.sql

# Run the ingestion benchmark: REPEATS x LANGS x TABLES, then summarize
bench:
    python3 bench/run_bench.py --repeats {{REPEATS}} --langs {{LANGS}} --tables {{TABLES}} --out results/bench_raw.jsonl
    python3 bench/summarize.py results/bench_raw.jsonl > results/bench_summary.md
    @cat results/bench_summary.md

# Transform benchmark (parse/clean/aggregate to fct_orders_daily grain).
# XFORM_LANGS may include postgres (SQL in the warehouse — not a fair SDK compare).
bench-transform:
    python3 bench/run_transform_bench.py --repeats {{REPEATS}} --langs {{XFORM_LANGS}} --tables {{XFORM_TABLES}} --out results/transform/bench_raw.jsonl
    python3 bench/summarize_transform.py results/transform/bench_raw.jsonl > results/transform/bench_summary.md
    @cat results/transform/bench_summary.md

# Re-summarize existing transform benchmark results
report-transform:
    python3 bench/summarize_transform.py results/transform/bench_raw.jsonl > results/transform/bench_summary.md
    @cat results/transform/bench_summary.md

# Same benchmark with the RustFS sink (Postgres -> gzip -> S3 multipart)
bench-s3:
    python3 bench/run_bench.py --dag ingest_bench_s3 --repeats {{REPEATS}} --langs {{LANGS}} --tables {{TABLES}} --out results/s3/bench_raw.jsonl
    python3 bench/summarize.py results/s3/bench_raw.jsonl > results/s3/bench_summary.md
    @cat results/s3/bench_summary.md

# Re-summarize existing raw S3 benchmark results
report-s3:
    python3 bench/summarize.py results/s3/bench_raw.jsonl > results/s3/bench_summary.md
    @cat results/s3/bench_summary.md

# Re-summarize existing raw benchmark results
report:
    python3 bench/summarize.py results/bench_raw.jsonl > results/bench_summary.md
    @cat results/bench_summary.md

# Regenerate README chart PNGs from results/ (host matplotlib; not added to the Docker image)
charts:
    python3 bench/plot_results.py

# Trigger orders_elt_pipeline once (INGEST_LANG=auto|go|java|ts|python TABLE=orders_1m|orders_10m) and wait
run:
    python3 bench/run_pipeline.py --lang {{INGEST_LANG}} --table {{TABLE}}

# Stop containers (keeps volumes/data)
down:
    {{COMPOSE}} down

# Stop containers and delete volumes
clean:
    {{COMPOSE}} down -v

# Follow the scheduler logs
logs:
    {{COMPOSE}} logs -f --tail=100 airflow-scheduler

# Show container status
ps:
    {{COMPOSE}} ps
