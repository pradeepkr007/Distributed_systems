FROM python:3.12-slim

WORKDIR /app
COPY services/monitoring_dashboard/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY services/monitoring_dashboard/main.py /app/main.py

EXPOSE 8085
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8085"]
