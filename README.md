# Trustworthy Data Platform

A self-healing data platform with **data contracts, lineage, automatic incident response and a governed AI assistant**. It catches bad data at the door, blocks it before it reaches business reports, finds exactly what it would have damaged, pauses only that part, alerts the owner, repairs the data and measures how long every step took.

**Demo video:** [watch it here](https://drive.google.com/file/d/1RMg5SmZeUd0Zgb-JmHkiy1tKdqKGSkBN/view?usp=sharing)

![Architecture](docs/architecture.png)

## The problem it addresses
Companies move data through many connected steps. When one step changes or breaks, dashboards quietly show wrong numbers, and teams then spend hours finding the cause. Typical failures:
- an upstream team renames a column and downstream jobs silently break
- a bug sends absurd values that pass basic validation and reach executives
- nobody knows which tables and reports a failure affects
- fixing the data by hand is slow, and recovery can overwrite good data
- AI assistants answer from outdated or restricted documents with no traceable source

## What it does (the closed loop)
1. **Contract check at the door.** Every record is checked against a YAML data contract. Bad records go to a dead letter queue (DLQ) with the reason; good records go to Bronze.
2. **Write-audit-publish.** Silver and Gold are built in staging, audited (6 checks for Silver, 4 for Gold), and published only if every check passes.
3. **Lineage.** Airflow reports every job and table to Marquez (OpenLineage), so the system knows what feeds what.
4. **Controller.** When a run fails it reads the failed check, asks Marquez for the blast radius (everything downstream), pauses only the affected Airflow pipelines, alerts the data owner, moves the bad rows to quarantine (or rolls Bronze back if it cannot isolate them), re-runs the pipeline and resumes everything. Every step and timing is logged.
5. **Dashboard.** Business numbers from trusted Gold data, pipeline health with live lineage (affected nodes turn red), and an incident view with timings.
6. **Governed AI assistant (RAG).** Answers questions such as "why did the pipeline fail?" from the platform's own records, always with sources. Chunks carry a source hash, restricted chunks are filtered by role before any search, stale sources are excluded, documents pass a quality gate before indexing, and generated answers are checked for citations and for numbers and names unsupported by the cited source.

## Measured results
Same failure both times: 500 orders with an amount of 9,999,999 (passes the contract, fails the business check).

| | Without the platform (naive pipeline) | With the platform |
|---|---|---|
| Bad orders that reached Silver and Gold | **500** | **0** |
| Gold revenue after the failure | INR 5,328,132,657 (**16.2x** the true INR 328,133,157) | unchanged |
| Detected by | nobody, the pipeline finished green | quality gate, automatically |
| Time to find the cause | 99 s (manual, best case) | **3.6 s** (clean run; 3.6 to 7.5 s across four runs) |
| Time to find what is affected | 101 s (manual, best case) | contained in **6.3 s** (clean run; 2.2 to 6.3 s across four runs) |
| Business saw wrong numbers | at least 5.2 min, plus the time to notice | **0 s** |
| Time until the data was correct again | 5.2 min after someone noticed (manual, best case) | **73 s**, automatic (clean run) |
| Human steps | 5 | **0** |

Recorded incidents (four runs of the controller):

| Incident | Detected after | Contained in | Fully recovered in | Recovery method |
|---|---|---|---|---|
| INC-20261215-185036 | 7.5 s | 2.2 s | 88.9 s | Bronze rolled back |
| INC-20261216-143118 | 5.7 s | 5.3 s | 96.1 s | Bronze rolled back |
| INC-20261216-192639 | 6.4 s | 5.1 s | 207.7 s | bad rows quarantined, good rows kept (run under heavy load with a live stream) |
| INC-20261220-142130 | 3.6 s | 6.3 s | **73.3 s** | bad rows quarantined, good rows kept (**clean run**, nothing else running) |

Other measurements: **1,020,200** orders processed through Bronze, Silver and Gold on a laptop with 8 GB of RAM. A renamed source column sent 20,000 orders to the DLQ, none reached Bronze, and all were replayed with zero loss. The assistant retrieved the right source for 8 of 8 test questions and leaked 0 restricted chunks to the analyst role. With the small local model (llama3.2:1b), generated answers mentioned the expected fact in 6 of 8 questions, cited valid sources in 7 of 8, and had all numbers and names supported by the cited source in 7 of 8, at about 43 s per answer (`evidence/rag_eval.txt`). The comparison table is in `evidence/comparison.json`. In the clean run the blast radius also listed the assistant's own index (`rag/chunks`, job `rag_index`), because the index reads the quality-check results; lineage covers the AI layer too.

**How to read these numbers.** Recovery time includes re-processing about one million orders, which both approaches must do, so the platform's advantage is zero exposure, automatic detection and no human effort, not raw speed. The manual times come from one run by the builder who already knew the failure, so they are a best case. The test set for the assistant is small and written by the builder, and a 1B-parameter model gives weaker answers than a larger one (it missed the expected fact on 2 of 8 questions), which is why sources are always shown.

## What changed from the original plan
| Planned | Built | Why |
|---|---|---|
| Spark + Iceberg on MinIO | Delta Lake through the Python `deltalake` library on local disk | one week, 8 GB laptop; same lakehouse ideas (layers, transactions, time travel) |
| Debezium change capture | Producer that follows the primary key of the orders table | setup time; it does not capture updates or deletes |
| Great Expectations | YAML contract plus custom Python checks | lighter and fully under our control |
| Tableau | Streamlit | free, code-only, live |
| pgvector with embeddings | keyword (BM25) retrieval over a small governed index | no model download, no extra RAM; weaker on synonyms |
| Olist dataset | synthetic orders | privacy, and full control to inject failures |

## Known limitations
- The data is synthetic; scale is about one million orders, not terabytes.
- Change capture is by polling, so updates and deletes in the source are not seen.
- Quarantine only isolates rows for the `amount_in_range` check; other failures fall back to rolling Bronze back, which also removes good rows ingested since the last good version.
- Roles in the assistant are chosen with a button; a real system would take them from a login.
- A small local language model can still be wrong. The claim check catches numbers and names unsupported by the cited source, not every error, and the sources are always shown.

## First-time setup (about 30 minutes, Windows 11 with WSL2)
Prerequisites: Windows 11 with WSL2 and Ubuntu 24.04, Docker Engine installed inside WSL, Python 3.12, git, and about 8 GB of RAM. Limit WSL to 5 GB by creating `%UserProfile%\.wslconfig` with `memory=5GB`, `processors=4` and `swap=4GB`. The first start downloads several GB of images and packages (5 to 10 minutes).

1. **Get the code and the Marquez lineage server.** The helper scripts expect this project in `~/trustplatform` and Marquez in `~/marquez`:
   ```bash
   git clone https://github.com/ckrishaupoojari-blip/trustworthy-data-platform.git ~/trustplatform
   git clone https://github.com/MarquezProject/marquez ~/marquez
   ```
2. **Python environment:**
   ```bash
   cd ~/trustplatform
   python3 -m venv .venv && source .venv/bin/activate
   pip install -r requirements.txt
   ```
3. **Airflow settings and folders:**
   ```bash
   mkdir -p logs plugins config lakehouse
   cp .env.example .env && sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env
   docker compose -f docker-compose.yaml up airflow-init
   ```
4. **Create the synthetic data** (Bronze, Silver, Gold and quality results; no streaming and no Docker needed for this step):
   ```bash
   python src/bootstrap_data.py --rows 200000
   ```
5. **Start the platform and give Marquez its first lineage:**
   ```bash
   ./start.sh
   ```
   Wait about 3 minutes, open Airflow (http://localhost:8080, user `airflow`, password `airflow`), switch on `orders_pipeline` and trigger it once, then open Marquez (http://localhost:3000).
6. **Run the dashboard and the controller** (two terminals, each with `cd ~/trustplatform && source .venv/bin/activate`):
   ```bash
   streamlit run dashboard.py
   python -W ignore src/controller.py
   ```

Optional streaming path: `./start.sh` also starts the source database and Redpanda. Create the topics once with `docker exec redpanda rpk topic create orders.raw orders.dlq`, then use `python src/generator.py --rows 200` and `./live.sh start 10 0.05`.
Optional assistant: install Ollama (`curl -fsSL https://ollama.com/install.sh | sh`), run `ollama pull llama3.2:1b`, then `python src/rag.py index` and `streamlit run assistant.py --server.port 8503`.

## Security note
Every password in this repository (`airflow` / `airflow`, database user `app` / `app`) is a **demo credential for a local machine only**. Do not expose these services to the internet. The `.env` file is not committed; copy `.env.example` instead.

## How to run (Windows 11, WSL2 Ubuntu, Docker, Python 3.12)
```bash
~/trustplatform/start.sh                     # Marquez, Redpanda, source DB, Airflow (wait about 3 minutes)
cd ~/trustplatform && source .venv/bin/activate
streamlit run dashboard.py                   # http://localhost:8501
python -W ignore src/controller.py           # the self-healing controller (separate terminal)
```
Run the failure demo: `python -W ignore src/inject_bronze.py bigamount`, then trigger `orders_pipeline` in Airflow (http://localhost:8080, user airflow / password airflow). Marquez is at http://localhost:3000.

Other commands:
```bash
./live.sh start 10 0.05 | stop | status      # live order stream (10 orders/s, 5% missing amounts)
python -W ignore src/experiment.py setup|fail|stopwatch|fix|report   # with-vs-without experiment
python -W ignore src/rag.py index|eval|ask "question" [--role analyst] [--llm ollama]
streamlit run assistant.py --server.port 8503                       # assistant page (start Ollama first)
./live.sh stop; ~/trustplatform/stop.sh      # shut everything down
```
A full walkthrough for presenting is in `docs/DEMO_SCRIPT.md`.

## Project structure
```
contracts/orders.yaml        data contract (schema, types, allowed values, owner)
src/contract.py              contract validation
src/generator.py, inject.py, live_generator.py   synthetic orders and failure injection
src/producer.py, ingest.py   database -> Redpanda -> contract check -> Bronze / DLQ
src/pipeline.py              Silver and Gold with write-audit-publish and quality checks
src/controller.py            self-healing controller
src/extras.py                two small pipelines used to show selective pausing
src/replay.py                replays DLQ records after a source fix
src/experiment.py            with-vs-without experiment
src/rag.py                   governed RAG assistant (index, ask, eval)
dags/                        Airflow DAGs (orders_pipeline, revenue_report, restaurant_catalog)
dashboard.py, assistant.py   Streamlit dashboard and assistant page
docs/runbook.md              knowledge document used by the assistant
docker-compose*.yml          Airflow, Redpanda and the source database
start.sh, stop.sh, live.sh   start and stop helpers
evidence/, alerts/           measured results, alert messages, CSV exports
```

## Technology and why
| Need | Choice | Why |
|---|---|---|
| Storage | Delta Lake (lakehouse) | transactions, schema control and time travel that a plain data lake lacks, cheaper and more open than a warehouse |
| Streaming | Redpanda | Kafka-compatible and light enough for a laptop |
| Orchestration | Apache Airflow 2.10 | industry standard, REST API for the controller, native OpenLineage support |
| Lineage | OpenLineage and Marquez | open standard with a queryable API for the blast radius |
| Transformations | DuckDB | fast SQL on a laptop, no cluster to run |
| Dashboard | Streamlit | free and live |
| Assistant | BM25 retrieval, local model through Ollama | private, free, runs offline |
