.PHONY: test run
run:
	uvicorn app.main:app --reload --port 8000
test:
	python -m pytest -q
