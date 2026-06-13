.PHONY: install kafka-up kafka-down producer streaming dashboard test clean

install:
	pip install -r requirements.txt

kafka-up:
	docker compose up -d
	@echo "Kafka UI → http://localhost:8080"

kafka-down:
	docker compose down

producer:
	PYTHONPATH=. python -m producer.kafka_producer

streaming:
	PYTHONPATH=. python -m streaming.spark_streaming

dashboard:
	PYTHONPATH=. streamlit run dashboard/app.py

test:
	PYTHONPATH=. pytest tests/ -v

clean:
	rm -rf delta/ checkpoints/ .pipeline.pids
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
