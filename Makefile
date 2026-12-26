.PHONY: test demo build release-check clean

test:
	PYTHONPATH=src python3 -m unittest discover -s tests -v

demo:
	PYTHONPATH=src python3 examples/demo.py

build:
	python3 -m build

release-check: test
	python3 -m compileall -q src tests examples
	@echo "Python SDK release kontrolü başarıyla tamamlandı."

clean:
	rm -rf dist build *.egg-info *.csv .pytest_cache
