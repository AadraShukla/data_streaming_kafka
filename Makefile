.PHONY: install kafka-up kafka-down producer streaming dashboard test clean

install:
	uv sync --all-groups

kafka-up:
	docker compose up -d
	@echo "Kafka UI → http://localhost:8080"

kafka-down:
	docker compose down

producer:
	PYTHONPATH=. uv run python -m producer.kafka_producer

streaming:
	PYTHONPATH=. uv run python -m streaming.spark_streaming

dashboard:
	PYTHONPATH=. uv run streamlit run dashboard/app.py

test:
	PYTHONPATH=. uv run pytest tests/ -v

clean:
	rm -rf delta/ checkpoints/ .pipeline.pids
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
