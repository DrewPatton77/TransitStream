FROM python:3.14-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY pyproject.toml ./
COPY src ./src
COPY config ./config
RUN pip install --no-cache-dir .
CMD ["python", "-m", "transitstream.collector.main"]
