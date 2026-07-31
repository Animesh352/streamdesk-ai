.PHONY: install test api worker demo docker-up

install:
	pip install -r requirements.txt
	pip install -e .

test:
	pytest

api:
	uvicorn streamdesk_ai.api:app --reload

worker:
	python -m streamdesk_ai.worker

demo:
	python -m streamdesk_ai.demo_producer

docker-up:
	docker compose up -d --build

