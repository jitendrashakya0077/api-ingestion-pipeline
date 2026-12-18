.PHONY: test demo clean

test:
	python -m pytest

demo:
	python scripts/demo.py

clean:
	rm -rf data state .pytest_cache
