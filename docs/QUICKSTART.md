# Quick Start Guide

Get the Webpage Vector Database Pipeline running in 5 minutes.

## Prerequisites

- Python 3.13+
- Docker & Docker Compose
- Databricks workspace with:
  - Vector Search endpoint
  - Embedding model endpoint (databricks-gte-large-en)
  - Personal access token with Vector Search permissions

## Installation Steps

### 1. Clone and Install

```bash
# Clone the repository (if from git)
git clone <repository-url>
cd WebpageVectorDB

# Install Python dependencies
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
# Copy example configuration
cp .env.example .env

# Edit .env with your credentials
nano .env  # or use your favorite editor
```

**Minimum required configuration:**
```bash
DATABRICKS_HOST=your-workspace.cloud.databricks.com
DATABRICKS_TOKEN=your-access-token
DATABRICKS_BASE_URL=https://your-workspace.cloud.databricks.net/serving-endpoints/
```

### 3. Start Kafka

```bash
docker-compose up -d

# Verify Kafka is running
docker ps | grep kafka
```

### 4. Run the Pipeline

**Terminal 1 - Start Producer:**
```bash
python3 producer.py
```
You should see: "Successfully connected to Kafka" and "Monitoring directory: ./webpages"

**Terminal 2 - Start Consumer:**
```bash
python3 consumer.py
```
You should see: "Connected to Kafka successfully!" and "Listening for webpage events..."

### 5. Test It

**Option A - Use pre-created test files from ToAdd/ folder:**
```bash
# Move a test file to webpages directory
mv ToAdd/machine_learning_fundamentals.html webpages/

# Or copy instead (to reuse later)
cp ToAdd/machine_learning_fundamentals.html webpages/
```

**Option B - Create your own test file:**
```bash
cat > webpages/test.html << 'EOF'
<!DOCTYPE html>
<html>
<head><title>Test</title></head>
<body>
<h1>Hello Vector Database</h1>
<p>This is a test webpage that will be chunked and embedded.</p>
</body>
</html>
EOF
```

**Expected output:**

**Producer terminal:**
```
Message sent successfully: ADD - test.html (Topic: webpage-events, Partition: 0, Offset: 0)
```

**Consumer terminal:**
```
============================================================
📥 Processing event: ADD - test.html
============================================================
🔄 Generating embedding for chunk 1/2...
🔄 Generating embedding for chunk 2/2...
✅ Successfully inserted 2 chunks for page_id: test.html
✅ Successfully processed ADD for test.html
```

## What Just Happened?

1. **Producer** detected new file → published to Kafka
2. **Kafka** stored the event
3. **Consumer** received event → chunked HTML
4. **Embeddings** generated for each chunk
5. **Vector Index** updated with new vectors

## Verify Data

Check your Databricks workspace:
- Navigate to Data → Vector Search
- Find index: `ath_catalog.ai_agent.webpage_vectors_index`
- Should see 2 vectors (one for each chunk)

## Common Issues

### "Connection refused" to Kafka
```bash
# Restart Kafka
docker-compose restart

# Check logs
docker-compose logs kafka
```

### "Invalid token" error
- Verify token in `.env` is correct
- Check token hasn't expired
- Ensure token has Vector Search permissions

### "Endpoint not found" error
- Create endpoint in Databricks: Compute → Vector Search → Create Endpoint
- Update `VECTOR_SEARCH_ENDPOINT` in `.env`

### Producer not detecting files
- Check `WATCH_DIRECTORY` path in `.env`
- Ensure directory exists: `mkdir -p webpages`
- Verify file extension matches `FILE_EXTENSION` in `.env`

## Next Steps

1. **Add more HTML files** from `ToAdd/` folder to `webpages/` directory
2. **Query your vector index** for semantic search
3. **Build a RAG application** using the indexed data
4. **Scale the consumer** for higher throughput
5. **Deploy to production** (see [DEPLOYMENT.md](DEPLOYMENT.md))

## Commands Reference

```bash
# Start services
docker-compose up -d          # Start Kafka
python3 producer.py           # Start file monitor
python3 consumer.py           # Start event processor

# Stop services
# Ctrl+C in each terminal, then:
docker-compose down           # Stop Kafka

# Reset Kafka (clear all messages)
docker-compose down -v        # Remove volumes
docker-compose up -d          # Restart fresh

# View logs
tail -f producer.log          # If running with > producer.log
docker-compose logs -f kafka  # Kafka logs

# Test configuration
python3 -c "from consumer import *; print('Config OK')"
```

## File Structure

```
WebpageVectorDB/
├── .env                    # Your configuration (DO NOT COMMIT)
├── .env.example            # Template configuration
├── producer.py             # File monitor → Kafka
├── consumer.py             # Kafka → Vector DB
├── requirements.txt        # Python dependencies
├── docker-compose.yml      # Kafka infrastructure
├── webpages/              # HTML files to process
│   └── .gitkeep
├── ToAdd/                 # Test HTML files (11 pre-created files)
│   ├── machine_learning_fundamentals.html
│   ├── cloud_computing_architecture.html
│   └── ... (9 more test files)
├── databricks_modules/
│   └── vector_db_process.py  # Vector DB operations
├── docs/
│   ├── QUICKSTART.md          # This file
│   ├── CONFIGURATION.md       # Config details
│   ├── DEPLOYMENT.md          # Production guide
│   └── CONTRIBUTING.md        # Customization guide
└── README.md              # Overview
```

## Getting Help

1. **Configuration issues**: See [CONFIGURATION.md](CONFIGURATION.md)
2. **Production deployment**: See [DEPLOYMENT.md](DEPLOYMENT.md)
3. **Customization & advanced features**: See [CONTRIBUTING.md](CONTRIBUTING.md)
4. **Architecture details**: See [../README.md](../README.md)

## Success Checklist

- [ ] Kafka running (`docker ps` shows kafka container)
- [ ] Producer connected (logs show "Successfully connected to Kafka")
- [ ] Consumer listening (logs show "Listening for webpage events")
- [ ] Test file added to `webpages/` (from ToAdd/ or custom)
- [ ] Producer detected file (logs show "Message sent successfully")
- [ ] Consumer processed file (logs show "Successfully inserted X chunks")
- [ ] Vectors visible in Databricks Vector Search

**All checked?** 🎉 Your pipeline is running!

Now you can move more files from `ToAdd/` to `webpages/` and they'll automatically be indexed for semantic search.
