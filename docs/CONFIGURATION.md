# Configuration Guide

This guide explains how to configure the Webpage Vector Database Pipeline for your environment.

## Setup Instructions

### 1. Copy Environment Template

```bash
cp .env.example .env
```

### 2. Configure Databricks

Edit `.env` and add your Databricks configuration:

```bash
# Required: Your Databricks workspace URL (without https://)
DATABRICKS_HOST=your-workspace.cloud.databricks.com

# Required: Databricks personal access token
DATABRICKS_TOKEN=dapiXXXXXXXXXXXXXXXXXXXXXXXXXXXX

# Required: Embedding API endpoint URL
DATABRICKS_BASE_URL=https://your-workspace.cloud.databricks.net/serving-endpoints/
```

**How to get these values:**
- `DATABRICKS_HOST`: Found in your Databricks workspace URL
- `DATABRICKS_TOKEN`: Generate from Databricks Settings → User Settings → Access Tokens
- `DATABRICKS_BASE_URL`: Same as host but with `/serving-endpoints/` path

### 3. Configure Vector Search

```bash
# Vector Search endpoint name (must exist in your Databricks workspace)
VECTOR_SEARCH_ENDPOINT=webpages

# Full path to your vector index (catalog.schema.index_name)
VECTOR_INDEX_NAME=ath_catalog.ai_agent.webpage_vectors_index

# Embedding model name (must be available in your workspace)
EMBEDDING_MODEL=databricks-gte-large-en

# Embedding dimension (1024 for databricks-gte-large-en)
EMBEDDING_DIMENSION=1024
```

**Prerequisites:**
- Create a Vector Search endpoint in Databricks UI (Compute → Vector Search)
- Ensure the embedding model endpoint is deployed and accessible

### 4. Configure Kafka (Optional)

Default values work for local development. Modify if needed:

```bash
# Comma-separated list of Kafka brokers
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Kafka topic name for webpage events
KAFKA_TOPIC=webpage-events

# Consumer group ID for offset management
KAFKA_CONSUMER_GROUP=webpage-vector-consumer

# Consumer timeout in milliseconds
KAFKA_CONSUMER_TIMEOUT_MS=5000
```

### 5. Configure File Monitoring (Optional)

```bash
# Directory to monitor for HTML files
WATCH_DIRECTORY=./webpages

# File extension to monitor
FILE_EXTENSION=.html
```

### 6. Configure Chunking (Optional)

```bash
# Maximum characters per chunk
CHUNK_SIZE=500

# Characters to overlap between chunks
CHUNK_OVERLAP=50
```

## Environment Variables Reference

### Required Variables

| Variable | Description | Example |
|----------|-------------|---------|
| `DATABRICKS_HOST` | Databricks workspace hostname | `adb-xxx.azuredatabricks.net` |
| `DATABRICKS_TOKEN` | Personal access token | `dapiXXXX...` |
| `DATABRICKS_BASE_URL` | Embedding API base URL | `https://...serving-endpoints/` |

### Optional Variables (with defaults)

| Variable | Default | Description |
|----------|---------|-------------|
| `VECTOR_SEARCH_ENDPOINT` | `webpages` | Vector search endpoint name |
| `VECTOR_INDEX_NAME` | `ath_catalog.ai_agent.webpage_vectors_index` | Index name |
| `EMBEDDING_MODEL` | `databricks-gte-large-en` | Model for embeddings |
| `EMBEDDING_DIMENSION` | `1024` | Embedding vector size |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker(s) |
| `KAFKA_TOPIC` | `webpage-events` | Topic name |
| `KAFKA_CONSUMER_GROUP` | `webpage-vector-consumer` | Consumer group |
| `KAFKA_CONSUMER_TIMEOUT_MS` | `5000` | Consumer timeout |
| `WATCH_DIRECTORY` | `./webpages` | Directory to monitor |
| `FILE_EXTENSION` | `.html` | File type to watch |
| `CHUNK_SIZE` | `500` | Max chunk size |
| `CHUNK_OVERLAP` | `50` | Chunk overlap |

## Security Best Practices

1. **Never commit `.env` file**
   - Already added to `.gitignore`
   - Contains sensitive tokens

2. **Rotate tokens regularly**
   - Generate new Databricks tokens periodically
   - Revoke old tokens after rotation

3. **Use least privilege**
   - Token should have minimum required permissions
   - Only: Vector Search access, embedding endpoint access

4. **Production deployment**
   - Use secrets management (Azure Key Vault, AWS Secrets Manager)
   - Set environment variables in deployment platform
   - Never hardcode tokens in code

## Validation

Test your configuration:

```bash
# Test imports
python3 -c "from consumer import *; print('✅ Configuration loaded')"

# Test producer (Ctrl+C to stop)
python3 producer.py

# Test consumer
python3 consumer.py
```

## Troubleshooting

### "Invalid token" error
- Verify `DATABRICKS_TOKEN` is correct
- Check token hasn't expired
- Ensure token has Vector Search permissions

### "Endpoint not found" error
- Verify `VECTOR_SEARCH_ENDPOINT` exists in Databricks
- Check endpoint is running (not stopped/terminated)

### "Model not found" error
- Verify `EMBEDDING_MODEL` is deployed
- Check model endpoint is accessible with your token

### Kafka connection errors
- Ensure Kafka is running: `docker-compose up -d`
- Check `KAFKA_BOOTSTRAP_SERVERS` is correct
- Verify network connectivity
