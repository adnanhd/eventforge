# python writes no bytecode into the checkout, so make docs and make test leave the tree clean
export PYTHONDONTWRITEBYTECODE = 1

PREFIX ?= $(HOME)/.local
MAN7DIR ?= $(PREFIX)/share/man/man7
# The recipes read these paths from the environment, so a path is never part of a command's text
export PREFIX MAN7DIR

.PHONY: help install install-package install-dev test test-cov lint format type-check clean build upload docs sphinx

help:
	@echo "make targets:"
	@echo "  install      install man/observer-pattern.7 into PREFIX/share/man/man7"
	@echo "  install-package  pip-install the package"
	@echo "  install-dev  pip-install with [dev] extras"
	@echo "  test         pytest"
	@echo "  test-cov     pytest + coverage report"
	@echo "  lint         ruff check + ruff format --check"
	@echo "  format       ruff format + ruff --fix"
	@echo "  type-check   mypy + pyright"
	@echo "  clean        remove build artefacts"
	@echo "  build        build sdist + wheel"
	@echo "  upload       twine upload dist/*"
	@echo "  docs         write man/observer-pattern.7 and site/observer-pattern/index.html"
	@echo "  sphinx       build sphinx docs"

# A library has no binary and no completions: its man page, section 7, is all that is installed.
install: man/observer-pattern.7
	install -Dm644 man/observer-pattern.7 "$$MAN7DIR/observer-pattern.7"
	! command -v makewhatis >/dev/null || makewhatis "$$PREFIX/share/man"

install-package:
	pip install -e .

install-dev:
	pip install -e ".[dev,docs]"

test:
	pytest tests/

test-cov:
	pytest tests/ --cov=eventforge --cov-report=html --cov-report=term-missing

lint:
	ruff check eventforge/ tests/ examples/
	ruff format --check eventforge/ tests/ examples/

format:
	ruff format eventforge/ tests/ examples/
	ruff check --fix eventforge/ tests/ examples/

type-check:
	mypy eventforge/
	-pyright eventforge/

clean:
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info/
	rm -rf htmlcov/
	rm -rf .coverage
	find . -type d -name __pycache__ -delete
	find . -type f -name "*.pyc" -delete

build: clean
	python -m build

upload: build
	python -m twine upload dist/*

# Writes man/observer-pattern.7 and site/observer-pattern/index.html; pandoc renders both from
# docs/observer-pattern.rst.
docs:
	OBSERVER_PATTERN_WRITE_DOCS=1 python3 -m pytest -q tests/test_pages.py

sphinx:
	cd docs && make html

check-all: format type-check lint test-cov
	@echo "All checks passed."
