
FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY requirements-ci.txt .

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements-ci.txt

COPY src/ ./src/
COPY tests/ ./tests/
COPY pytest.ini .

CMD ["python", "-m", "pytest", "-m", "not integration", "-q"]
