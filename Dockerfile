FROM python:3.13-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./
USER 10001
CMD ["sh","-c","exec uvicorn $SERVICE:app --host 0.0.0.0 --port 8000"]
