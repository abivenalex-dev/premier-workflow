FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir "mistralai-workflows[mistralai]>=3.17.1" "pydantic>=2.14.1"

COPY worker.py /app/worker.py

RUN useradd --create-home appuser
USER appuser

CMD ["python", "worker.py"]
