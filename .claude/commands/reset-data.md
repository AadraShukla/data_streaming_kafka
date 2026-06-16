Reset all pipeline data: Delta Lake tables and Spark streaming checkpoints.

⚠️  This is destructive and cannot be undone. Ask the user to confirm before deleting anything.

After confirmation:
1. Delete the `delta/` directory — removes `stock_raw` and `stock_aggregated` Delta tables
2. Delete the `checkpoints/` directory — removes Spark streaming offset tracking

Use PowerShell:
```powershell
Remove-Item -Recurse -Force delta     -ErrorAction SilentlyContinue
Remove-Item -Recurse -Force checkpoints -ErrorAction SilentlyContinue
```

After deletion, confirm what was removed and remind the user to restart the pipeline (run `start.bat` again).

Kafka topic data (`stock-ticks`) is NOT reset by this command. To also purge Kafka:
```
docker compose down -v
docker compose up -d
```

Only suggest the Kafka reset if the user explicitly asks for a full clean slate.
