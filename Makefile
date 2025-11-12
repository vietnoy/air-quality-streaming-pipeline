.PHONY: start stop restart logs test clean install
.PHONY: produce-aqicn consume-aqicn
.PHONY: spark-aqicn spark-joint archive-aqicn

# Start all services
start:
	docker-compose up -d
	@echo "Services started! Access Redpanda Console at http://localhost:8080"

# Stop all services
stop:
	docker-compose down

# Restart all services
restart: stop start

# View logs
logs:
	docker-compose logs -f

# Clean up
clean:
	docker-compose down -v
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true

# Install dependencies
install:
	python3 -m venv venv
	./venv/bin/pip install -r requirements.txt
	@echo "Virtual environment created! Activate it with: source venv/bin/activate"

# Produce AQICN data to Kafka
produce-aqicn:
	python scripts/produce_aqicn.py --city hanoi

# Consume AQICN data from Kafka
consume-aqicn:
	python scripts/consumer_aqicn.py

# Run Spark streaming for AQICN
spark-aqicn:
	python scripts/run_spark_aqicn.py

# Run Spark streaming for multi-city comparison
spark-joint:
	python scripts/run_joint_streaming.py

# Archive AQICN data to MinIO (cold storage)
archive-aqicn:
	python scripts/run_cold_storage_aqicn.py

# Format code
format:
	black src/ scripts/ tests/

# Check code style
lint:
	flake8 src/ scripts/ tests/

# Show help
help:
	@echo "Available commands:"
	@echo "  make start           - Start all Docker services"
	@echo "  make stop            - Stop all Docker services"
	@echo "  make restart         - Restart all services"
	@echo "  make logs            - View service logs"
	@echo "  make test            - Run tests"
	@echo "  make clean           - Clean up containers and cache"
	@echo "  make install         - Install Python dependencies"
	@echo "  make produce-aqicn   - Produce AQICN data to Kafka"
	@echo "  make consume-aqicn   - Consume AQICN data from Kafka"
	@echo "  make spark-aqicn     - Run Spark streaming for AQICN"
	@echo "  make spark-joint     - Run Spark streaming for multi-city comparison"
	@echo "  make archive-aqicn   - Archive AQICN data to MinIO"
	@echo "  make format          - Format code with black"
	@echo "  make lint            - Check code style with flake8"
