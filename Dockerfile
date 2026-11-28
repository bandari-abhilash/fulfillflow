FROM python:3.12.8-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir '.[orchestration,streaming]'
COPY dbt ./dbt
CMD ["fulfillflow", "demo"]

