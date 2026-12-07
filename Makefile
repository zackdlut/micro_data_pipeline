.PHONY: setup test test-all memtest demo clean

setup:
	uv sync

test:
	uv run pytest

test-all:
	uv run pytest -m ""

memtest:
	bash scripts/memtest.sh

demo:
	uv run pipeline-cli run --config examples/quickstart.yaml

clean:
	rm -rf out .pytest_cache
