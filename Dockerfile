FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends python3 ca-certificates tzdata && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY *.py subscriptions.json ./
ENTRYPOINT ["python3", "paperwatch.py"]
CMD ["serve"]
