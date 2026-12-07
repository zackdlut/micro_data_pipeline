FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY pyproject.toml README.md PLUGIN_GUIDE.md ARCHITECTURE.md ./
COPY src ./src
RUN pip install .
COPY examples ./examples
COPY tools ./tools

ENTRYPOINT ["pipeline-cli"]
CMD ["--help"]
