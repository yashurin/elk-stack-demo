FROM python:3.9-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/main.py .
COPY shared/structured_logging.py .
CMD ["python", "-u", "main.py"]
