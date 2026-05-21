PYTHON ?= python3
CSV ?= PS_20174392719_1491204439457_log.csv
LIMIT ?=

.PHONY: install prepare apply materialize offline online stream monitor notebook redis-up redis-down clean-generated

install:
	$(PYTHON) -m venv .venv
	. .venv/bin/activate && pip install --upgrade pip
	. .venv/bin/activate && pip install -r requirements.txt

redis-up:
	docker compose up -d redis

redis-down:
	docker compose down

prepare:
	. .venv/bin/activate && $(PYTHON) scripts/prepare_paysim_features.py --csv-path "$(CSV)" $(if $(LIMIT),--limit $(LIMIT),)

apply:
	. .venv/bin/activate && cd feature_repo && feast apply

materialize:
	. .venv/bin/activate && $(PYTHON) scripts/materialize.py

offline:
	. .venv/bin/activate && $(PYTHON) scripts/query_offline.py

online:
	. .venv/bin/activate && $(PYTHON) scripts/query_online.py

stream:
	. .venv/bin/activate && $(PYTHON) scripts/push_stream_features.py

monitor:
	. .venv/bin/activate && $(PYTHON) scripts/monitor_features.py

notebook:
	. .venv/bin/activate && jupyter lab notebooks/training_and_serving.ipynb

clean-generated:
	rm -rf feature_repo/data feature_repo/.feast

