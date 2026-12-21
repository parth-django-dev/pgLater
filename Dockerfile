FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src/ src/
RUN python -m pip install --no-cache-dir .
COPY migrations/ migrations/
COPY examples/ examples/
COPY chaos/run_chaos.py chaos/
ENV PYTHONPATH=/app:/app/chaos
CMD ["pglater", "worker"]
