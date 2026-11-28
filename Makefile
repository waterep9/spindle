PY := .venv/Scripts/python.exe
ifeq ($(OS),)
	PY := .venv/bin/python
endif

.PHONY: install run test lint scenarios loadtest demo docker-build clean

install:
	python -m venv .venv && $(PY) -m pip install -r requirements-dev.txt

run:
	$(PY) -m uvicorn spindle.main:create_app --factory --host 127.0.0.1 --port 8080

test:
	$(PY) -m pytest -q

lint:
	$(PY) -m pyflakes spindle tests scripts

demo:
	$(PY) scripts/demo_data.py --base http://127.0.0.1:8080

scenarios:
	$(PY) scripts/scenarios.py --base http://127.0.0.1:8080 --data ./data

loadtest:
	$(PY) scripts/loadtest.py --base http://127.0.0.1:8080

docker-build:
	docker build -t spindle:0.1.0 .

clean:
	$(PY) -c "import shutil; shutil.rmtree('data', ignore_errors=True)"
