FROM python:3.12-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends git && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /usr/app/dbt

COPY docker/dbt/requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY dbt .

CMD ["tail", "-f", "/dev/null"]