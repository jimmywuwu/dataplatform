# Platform runtime for python-batch jobs: python 3.12 + duckdb (httpfs preinstalled, so jobs need no network for extensions) + boto3 + zstandard.
# Build and load into kind:  make python-runtime
FROM python:3.12-slim
RUN useradd --uid 1000 --create-home app
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt
USER 1000
ENV HOME=/home/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN python -c "import duckdb; duckdb.sql('INSTALL httpfs'); duckdb.sql('LOAD httpfs')"
WORKDIR /work
