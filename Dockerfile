FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY nileflow ./nileflow
COPY examples ./examples
RUN pip install --no-cache-dir . && useradd --uid 10001 --create-home runner
USER 10001
WORKDIR /tmp
ENTRYPOINT ["python", "/app/examples/pipeline.py"]
