.PHONY: check stress
check:
	python -m pytest tests -q
	python examples/pipeline.py
stress:
	PYTHONPATH=. python benchmarks/dag_workload.py
