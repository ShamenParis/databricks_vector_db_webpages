# Deployment Guide

This guide provides instructions for deploying the Webpage Vector Database Pipeline to production environments.

## Pre-Deployment Checklist

- [ ] All configuration in `.env` (no hardcoded values)
- [ ] `.env` added to `.gitignore`
- [ ] `.env.example` provided for reference
- [ ] Databricks Vector Search endpoint created
- [ ] Embedding model endpoint deployed and accessible
- [ ] Kafka cluster accessible
- [ ] Dependencies installed (`pip install -r requirements.txt`)

## Production Deployment

### 1. Environment Setup

**Do NOT copy `.env` file to production servers**

Instead, set environment variables directly:

#### On Linux/Unix:
```bash
export DATABRICKS_HOST="your-workspace.cloud.databricks.com"
export DATABRICKS_TOKEN="your-token"
export DATABRICKS_BASE_URL="https://your-workspace.cloud.databricks.net/serving-endpoints/"
```

#### Using systemd (service file):
```ini
[Service]
Environment="DATABRICKS_HOST=your-workspace.cloud.databricks.com"
Environment="DATABRICKS_TOKEN=your-token"
Environment="DATABRICKS_BASE_URL=https://..."
```

#### Using Docker:
```bash
docker run -d \
  -e DATABRICKS_HOST="your-workspace.cloud.databricks.com" \
  -e DATABRICKS_TOKEN="your-token" \
  -e DATABRICKS_BASE_URL="https://..." \
  your-image:tag
```

#### Using Kubernetes:
```yaml
apiVersion: v1
kind: Secret
metadata:
  name: databricks-secrets
type: Opaque
stringData:
  databricks-host: your-workspace.cloud.databricks.com
  databricks-token: your-token
  databricks-base-url: https://...
---
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
      - name: consumer
        envFrom:
        - secretRef:
            name: databricks-secrets
```

### 2. Secrets Management

**Use a secrets manager in production:**

#### Azure Key Vault
```python
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

credential = DefaultAzureCredential()
client = SecretClient(vault_url="https://your-vault.vault.azure.net/", credential=credential)

os.environ["DATABRICKS_TOKEN"] = client.get_secret("databricks-token").value
```

#### AWS Secrets Manager
```python
import boto3
import json

client = boto3.client('secretsmanager', region_name='us-east-1')
response = client.get_secret_value(SecretId='databricks-credentials')
secrets = json.loads(response['SecretString'])

os.environ["DATABRICKS_TOKEN"] = secrets["token"]
```

#### HashiCorp Vault
```python
import hvac

client = hvac.Client(url='https://vault.example.com')
client.token = 'your-vault-token'

secret = client.secrets.kv.v2.read_secret_version(path='databricks')
os.environ["DATABRICKS_TOKEN"] = secret['data']['data']['token']
```

### 3. Running as Services

#### Systemd Service Files

**Producer Service** (`/etc/systemd/system/webpage-producer.service`):
```ini
[Unit]
Description=Webpage Vector DB Producer
After=network.target kafka.service

[Service]
Type=simple
User=vectordb
WorkingDirectory=/opt/webpage-vectordb
ExecStart=/usr/bin/python3 producer.py
Restart=always
RestartSec=10

# Environment variables
EnvironmentFile=/etc/webpage-vectordb/config.env

# Logging
StandardOutput=append:/var/log/webpage-vectordb/producer.log
StandardError=append:/var/log/webpage-vectordb/producer.error.log

[Install]
WantedBy=multi-user.target
```

**Consumer Service** (`/etc/systemd/system/webpage-consumer.service`):
```ini
[Unit]
Description=Webpage Vector DB Consumer
After=network.target kafka.service

[Service]
Type=simple
User=vectordb
WorkingDirectory=/opt/webpage-vectordb
ExecStart=/usr/bin/python3 consumer.py
Restart=always
RestartSec=10

# Environment variables
EnvironmentFile=/etc/webpage-vectordb/config.env

# Logging
StandardOutput=append:/var/log/webpage-vectordb/consumer.log
StandardError=append:/var/log/webpage-vectordb/consumer.error.log

[Install]
WantedBy=multi-user.target
```

**Enable and start:**
```bash
sudo systemctl enable webpage-producer webpage-consumer
sudo systemctl start webpage-producer webpage-consumer
sudo systemctl status webpage-producer webpage-consumer
```

### 4. Docker Deployment

**Dockerfile:**
```dockerfile
FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Create webpages directory
RUN mkdir -p webpages

# Run as non-root user
RUN useradd -m -u 1000 vectordb && chown -R vectordb:vectordb /app
USER vectordb

CMD ["python3", "consumer.py"]
```

**docker-compose.yml (Production):**
```yaml
version: '3.8'

services:
  kafka:
    image: confluentinc/cp-kafka:7.6.0
    environment:
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_NODE_ID: 1
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka:9092'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka:9093'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_LISTENERS: 'PLAINTEXT://kafka:9092,CONTROLLER://kafka:9093'
    volumes:
      - kafka-data:/var/lib/kafka/data
    healthcheck:
      test: ["CMD", "kafka-broker-api-versions", "--bootstrap-server", "localhost:9092"]
      interval: 10s
      timeout: 5s
      retries: 5

  producer:
    build: .
    command: python3 producer.py
    depends_on:
      kafka:
        condition: service_healthy
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
      DATABRICKS_HOST: ${DATABRICKS_HOST}
      DATABRICKS_TOKEN: ${DATABRICKS_TOKEN}
      DATABRICKS_BASE_URL: ${DATABRICKS_BASE_URL}
    volumes:
      - ./webpages:/app/webpages
    restart: unless-stopped

  consumer:
    build: .
    command: python3 consumer.py
    depends_on:
      kafka:
        condition: service_healthy
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
      DATABRICKS_HOST: ${DATABRICKS_HOST}
      DATABRICKS_TOKEN: ${DATABRICKS_TOKEN}
      DATABRICKS_BASE_URL: ${DATABRICKS_BASE_URL}
      VECTOR_SEARCH_ENDPOINT: ${VECTOR_SEARCH_ENDPOINT}
      VECTOR_INDEX_NAME: ${VECTOR_INDEX_NAME}
      EMBEDDING_MODEL: ${EMBEDDING_MODEL}
    restart: unless-stopped
    deploy:
      replicas: 2  # Scale consumers

volumes:
  kafka-data:
```

**Run with:**
```bash
docker-compose up -d --scale consumer=3
```

### 5. Kubernetes Deployment

See `k8s/` directory for full manifests.

**Quick deploy:**
```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/secrets.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/producer-deployment.yaml
kubectl apply -f k8s/consumer-deployment.yaml
```

### 6. Monitoring

#### Health Checks

Add health check endpoints:

```python
# health_check.py
from flask import Flask, jsonify

app = Flask(__name__)

@app.route('/health')
def health():
    return jsonify({"status": "healthy"}), 200

@app.route('/ready')
def ready():
    # Check Kafka connectivity
    # Check Databricks connectivity
    return jsonify({"status": "ready"}), 200

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8080)
```

#### Metrics

Use Prometheus for metrics:
- Events processed per second
- Processing latency
- Error rates
- Kafka lag

#### Logging

Centralize logs:
- Use ELK stack (Elasticsearch, Logstash, Kibana)
- Or cloud logging (CloudWatch, Azure Monitor, Google Cloud Logging)

### 7. Scaling

**Horizontal Scaling:**
- Run multiple consumer instances
- Kafka will distribute partitions across consumers
- Use `--scale consumer=N` with docker-compose

**Vertical Scaling:**
- Increase CPU/memory for embedding generation
- Batch embedding requests if using external API

### 8. Security

1. **Network Security:**
   - Use TLS for Kafka connections
   - Enable VPC/VNET security groups
   - Firewall rules for Databricks endpoints

2. **Authentication:**
   - Use service accounts, not personal tokens
   - Rotate credentials regularly (30-90 days)
   - Use managed identities where possible

3. **Authorization:**
   - Least privilege access
   - Read-only for producer on vector index
   - Write-only for consumer on vector index

4. **Secrets:**
   - Never log tokens
   - Use secrets managers
   - Encrypt secrets at rest

### 9. Backup and Recovery

1. **Kafka:**
   - Configure replication factor > 1
   - Enable log retention
   - Regular snapshots of Kafka data

2. **Vector Index:**
   - Databricks provides automatic backups
   - Test recovery procedures
   - Document disaster recovery plan

### 10. Performance Tuning

1. **Kafka:**
   - Increase partitions for parallelism
   - Tune batch size and linger time
   - Monitor consumer lag

2. **Vector Processing:**
   - Batch embedding requests
   - Use connection pooling
   - Cache frequently accessed data

3. **Databricks:**
   - Use appropriate endpoint size
   - Enable auto-scaling if available
   - Monitor query performance

## Rollback Procedure

If deployment fails:

1. **Stop new services:**
   ```bash
   systemctl stop webpage-producer webpage-consumer
   # or
   docker-compose down
   ```

2. **Restore configuration:**
   ```bash
   git checkout HEAD~1 .env.example
   ```

3. **Restart old version:**
   ```bash
   git checkout <previous-tag>
   systemctl start webpage-producer webpage-consumer
   ```

## Support

For production issues:
- Check logs: `journalctl -u webpage-consumer -f`
- Monitor metrics dashboard
- Review Databricks query history
- Check Kafka consumer lag
