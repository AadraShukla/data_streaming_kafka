Show recent log output from all pipeline components. Display each section with a clear header.

Run these in order:

1. **Kafka broker logs** (last 30 lines):
   ```
   docker logs kafka --tail 30 2>&1
   ```

2. **Delta table write progress** — count Parquet files in each table to show data volume:
   ```powershell
   (Get-ChildItem delta/stock_raw       -Filter *.parquet -Recurse -ErrorAction SilentlyContinue).Count
   (Get-ChildItem delta/stock_aggregated -Filter *.parquet -Recurse -ErrorAction SilentlyContinue).Count
   ```

3. **Checkpoint state** — list the latest checkpoint files in `checkpoints/raw` and `checkpoints/aggregated` to show the last committed Kafka offset batch.

If a source doesn't exist, say so rather than erroring. Highlight any lines containing ERROR or WARN. Keep the output concise — summarise rather than dumping everything if it's very long.
