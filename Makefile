.PHONY: up down logs ps load bench chaos topics pipeline

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

topics:
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

# Batch + risque + historique MongoDB + synchro Odoo
pipeline:
	python scripts/pipeline_quotidien.py

# Benchmarks et tests de panne (arreter le job de streaming reel avant)
# A implementer dans les prochaines taches
load:
	@echo "TODO : export des lots + generateur de ventes"

bench:
	python scripts/banc_essai.py perf

chaos:
	python scripts/banc_essai.py pannes
