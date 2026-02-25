FROM python:3.9-slim
RUN pip install --no-cache-dir google-cloud-pubsub
WORKDIR /app
COPY *.json /app/
COPY main.py /app/
CMD ["python", "main.py"]
