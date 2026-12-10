FROM python:3.11-slim
WORKDIR /app
RUN mkdir -p /var/log/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY service.py .
CMD ["uvicorn", "service:app", "--host", "0.0.0.0", "--port", "8001"]