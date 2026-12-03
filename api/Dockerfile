FROM python:3.11-slim
WORKDIR /app

RUN pip install 'Flask>=3.1,<4' 'gunicorn>=23,<24' 'redis>=6,<8'

COPY app.py .
CMD ["gunicorn", "--bind", "0.0.0.0:8080", "app:app"]
