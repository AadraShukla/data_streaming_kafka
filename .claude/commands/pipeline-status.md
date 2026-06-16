Check the current status of every component in the stock streaming pipeline and display a clear summary table.

Run these checks:

1. **Kafka broker**: `docker ps --filter "name=kafka" --format "table {{.Names}}\t{{.Status}}"`
2. **Open ports**: `netstat -ano | findstr ":9092 :8080 :8501"` — confirms Kafka, Kafka UI, and Streamlit are listening
3. **Delta tables**: Check whether `delta/stock_raw` and `delta/stock_aggregated` exist; count their `.parquet` files to show how much data has been written
4. **Checkpoints**: Check whether `checkpoints/raw` and `checkpoints/aggregated` exist

Display the result as a compact status table, e.g.:

```
Component         Status      Detail
────────────────────────────────────────────────
Kafka broker      ✅ UP       port 9092
Kafka UI          ✅ UP       http://localhost:8080
Producer          ✅ UP       port 9092 reachable
Spark streaming   ✅ UP       checkpoint present
Dashboard         ✅ UP       http://localhost:8501
Delta stock_raw   ✅ 42 files delta/stock_raw
Delta stock_agg   ✅ 18 files delta/stock_aggregated
```

Mark missing or failed components as ❌ DOWN or ⚠️ UNKNOWN. If any component is down, suggest the fix (e.g. "run start.bat" or "run docker compose up -d").
