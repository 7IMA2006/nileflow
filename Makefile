PYTHONPATH := .
export PYTHONPATH

.PHONY: demo text test check smoke stress
demo:
	python -m examples.pipeline
text:
	python -m examples.arabic_text_pipeline
test:
	python -m pytest tests -q
check: test demo
smoke:
	python scripts/api_smoke.py
stress:
	python benchmarks/dag_workload.py
