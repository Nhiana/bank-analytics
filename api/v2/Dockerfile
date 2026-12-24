# Banking Customer and Loan Analytics API v2 - the same image runs on ECS Fargate and on EKS
#   docker build -t priyanka-bank-api:v2 -f api/v2/Dockerfile .      (from the project folder)
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir flask==3.1.* gunicorn==23.* boto3
COPY api/app.py api/v2/bank_api_v2.py ./
# do not run as root inside the container
RUN useradd --uid 10001 --no-create-home bank
USER 10001
EXPOSE 5000
CMD ["gunicorn", "--bind", "0.0.0.0:5000", "--workers", "2", "--timeout", "300", "--worker-tmp-dir", "/dev/shm", "bank_api_v2:app"]
