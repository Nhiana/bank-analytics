# BankGuard KPI API in a container
#   docker build -t priyanka-bank-api -f api/Dockerfile .
#   docker run --rm -p 5000:5000 --env-file .env priyanka-bank-api
FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir flask psycopg2-binary gunicorn
COPY api/app.py .
EXPOSE 5000
CMD ["gunicorn", "--bind", "0.0.0.0:5000", "app:app"]
