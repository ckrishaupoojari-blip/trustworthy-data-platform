# Demo script (about 10 minutes)

Rule of thumb: **never improvise commands on stage.** Paste them from this page. Record a backup video of a perfect run first (see the end).

## 30 minutes before
1. Plug in the laptop. Close every app except Chrome and Windows Terminal. Close all extra Chrome tabs. Turn on Do Not Disturb (Win + N).
2. Open one Ubuntu terminal and run the prepared start-up script (it asks for your password once, from any folder):
   ```bash
   ~/trustplatform/demo_prep.sh
   ```
   It starts the platform, switches off the parts the demo does not need (saves about 1.5 GB of RAM), and waits until the Airflow API answers quickly. **Wait for the final line "READY for the demo" and check that `Airflow API status: 200` was printed.** Do not run Ollama or the live stream while this stack is up.
3. Open three Ubuntu tabs, each starting with `cd ~/trustplatform` and `source .venv/bin/activate`:
   - **Tab A:** `streamlit run dashboard.py`
   - **Tab B:** `python -W ignore src/controller.py`
   - **Tab C:** free for commands
4. In Chrome keep three tabs: the dashboard (http://localhost:8501, "Pipeline health & lineage" tab), Airflow (http://localhost:8080, open `orders_pipeline`, Graph view, login airflow / airflow), and Marquez (http://localhost:3000, open dataset `lakehouse` / `gold/daily_city_sales`).
5. **Warm-up run:** in Airflow click Trigger on `orders_pipeline` and wait for 6 green boxes. This also records the restore point. Check the dashboard banner is green.

## Scene 1: the problem (1 min)
Show the screenshot of the naive dashboard: revenue about INR 5.3 billion under a green "healthy" banner.
> "A bug sent 500 orders with an absurd amount. The pipeline finished green, nobody was alerted, and revenue is 16 times too high. Companies hit this every day: the pieces exist separately, but nothing connects detection, impact and recovery."

## Scene 2: the idea (1 min)
Show `architecture.png`.
> "Contracts at the door, quality gates before publishing, lineage to know the blast radius, and a controller that closes the loop automatically. Plus an AI assistant that answers from our own incident records, with sources."

## Scene 3: healthy platform (1.5 min)
- Dashboard: Business tab (about a million orders, trusted Gold data), then the Pipeline health tab: three pipelines running, quality checks, the lineage graph.
- Airflow: six green boxes.
- Marquez: the lineage graph from `bronze/orders` to `gold/executive_report`.
> "Every box is a real job. Marquez knows who feeds whom, and that is what lets us find the blast radius."

## Scene 4: the failure (3.5 min)
In **Tab C**:
```bash
python -W ignore src/inject_bronze.py bigamount
```
> "I just pushed 500 bad orders. They pass the contract, so only a business check can catch them."

In Airflow click Trigger on `orders_pipeline`. Then walk through, in this order:
1. **Airflow graph:** `silver_audit` turns red, the five steps after it are orange (blocked).
2. **Tab B (controller):** read the lines as they appear: DETECTED, BLAST_RADIUS, PAUSED, ALERT_SENT, QUARANTINED.
3. **Dashboard:** red banner, `orders_pipeline` and `revenue_report` paused, `restaurant_catalog` still running, red nodes in the lineage graph.
> "It found the cause in seconds, asked lineage what is downstream, paused only the affected pipelines, alerted the owner, and moved only the bad rows to quarantine."

Recovery takes about 75 seconds (73 s in our clean run); keep talking while it runs:
> "Now it re-runs the pipeline on a million orders and resumes everything by itself. No human touched anything."

Finish when the banner turns green and the pipelines show running again.

## Scene 5: the proof (1 min)
Dashboard, **Incidents** tab: the incident table with detection, containment and recovery times, then scroll to the **with vs without** table.
> "Without the platform: 500 bad orders reached the business, nobody noticed, five manual steps, five minutes at best. With it: zero bad orders reached Gold, automatic detection in under four seconds, zero human steps."

## Scene 6: the assistant (2 min)
**Before the recording**, with the platform stopped, make sure the model server answers and pre-load the model so the first answer is not slow (the very first answer took over two minutes on this laptop):
```bash
curl -s localhost:11434        # should print: Ollama is running   (if it prints nothing, run: ollama serve in a new tab)
curl -s localhost:11434/api/generate -d '{"model":"llama3.2:1b","prompt":"hi","stream":false,"keep_alive":"30m"}' > /dev/null
```
In **Tab C**:
```bash
~/trustplatform/stop.sh
```
(frees RAM) Then in a new tab:
```bash
cd ~/trustplatform && source .venv/bin/activate
python -W ignore src/rag.py index              # refresh with the newest incident
streamlit run assistant.py --server.port 8503  # http://localhost:8503
```
- Engineer, "Local AI model": ask **"What happens to the bad rows?"** or **"What does the amount_in_range check verify?"**, then open the sources. (Answers vary slightly between runs. **Rehearse your exact questions** and keep the ones that answer clearly. In our evaluation these two had correct, cited, supported answers.)
- Switch to **analyst** and ask **"Which pipelines were paused?"**: technical sources are hidden, and the answer says the information is not available.
> "It only answers from our own records, shows its sources, hides technical sources by role, and excludes outdated sources. If the model cites something its source does not support, it warns. The model here is small, so the sources are the point."

## Scene 7: honesty (30 s)
> "The data is synthetic and about a million orders. Change capture is by polling. Manual times are a best case. The assistant's roles are demonstrated, not authenticated. Next steps: log-based change capture, more quarantine rules, embeddings."

## Likely questions and honest answers
- **Is this real company data?** No. Companies do not share it, and we needed to inject known failures to measure results. The schema models a food-delivery orders table.
- **Does this already exist?** The parts do (Airflow, OpenLineage, quality tools, paid observability products). Our contribution is the lightweight, self-hosted closed loop: detect, find the blast radius, pause only what is affected, repair, measure.
- **Why not Spark and Iceberg, Debezium, Tableau?** Original plan; changed to fit one week and an 8 GB laptop (see the table in the README).
- **Why keyword search, not embeddings?** Tiny corpus, no model download or extra RAM; embeddings are the natural next step for questions worded very differently from the documents.
- **What if recovery is wrong?** Bad rows are quarantined, never deleted. If rows cannot be isolated it falls back to a Bronze rollback, which is a known limitation. If automatic recovery fails, pipelines stay paused and the owner is alerted.
- **Why is the AI answer sometimes weak?** It is a small 1B-parameter model running on a laptop CPU. Retrieval is solid (8 of 8 test questions found the right source); the answers are checked for citations and for unsupported numbers and names, and the sources are always shown. A larger model improves answers.
- **Does it scale?** Tested to about a million orders on a laptop. The design (lineage, contracts, gates) does not depend on size, but we have not tested terabytes.

## If something goes wrong on stage
- **Controller shows `(controller hiccup ...)`:** that is normal when Airflow is slow. It keeps running and retries. If it was ever stopped while a run failed, restart it with `python -W ignore src/controller.py --since-minutes 10` and it handles that failure.
- Stay calm and say "let me show the recorded run", then play the backup video.
- To reset the data after a stuck demo (stack running):
  ```bash
  python -W ignore - <<'PY'
  from deltalake import DeltaTable
  DeltaTable("lakehouse/bronze/orders").delete("amount > 10000 OR amount < 0")
  PY
  ```
  Then unpause `orders_pipeline` and `revenue_report` in Airflow (the toggle) and trigger `orders_pipeline` once.

## Recording the backup video
1. Set the screen to 1920x1080 if possible. Close notifications (Do Not Disturb).
2. Press **Win + Shift + R** (Snipping Tool screen recording), choose the full screen, click Start, and perform the whole demo above. Stop with the toolbar. (Alternative: Xbox Game Bar, Win + Alt + R, which records one app window at a time.)
3. Rehearse twice without recording first. Record the final take only when a rehearsal runs cleanly.
4. Save the video next to the project and keep a second copy on a USB drive.
