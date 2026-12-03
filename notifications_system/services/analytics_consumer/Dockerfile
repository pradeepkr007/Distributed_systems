FROM python:3.12-slim

WORKDIR /app
COPY services/analytics_consumer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY services/analytics_consumer/main.py /app/main.py

CMD ["python", "-u", "main.py"]
