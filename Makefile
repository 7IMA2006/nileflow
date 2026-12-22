PYTHONPATH := .
export PYTHONPATH

.PHONY: demo test check smoke stress
demo:
	python -m examples.pipeline
test:
	python -m pytest tests -q
check: test demo
smoke:
	python scripts/api_smoke.py
stress:
	python benchmarks/dag_workload.py
