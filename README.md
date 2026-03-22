# Webpage Vector Database Pipeline

A complete event-driven pipeline for monitoring HTML webpage changes and syncing them to Databricks Vector Search via Kafka.

## 🚀 Quick Start

**New users**: See [docs/QUICKSTART.md](docs/QUICKSTART.md) for a 5-minute setup guide.

**Test files ready**: The `ToAdd/` folder contains 11 pre-created HTML test files. See [docs/FOLDER_STRUCTURE.md](docs/FOLDER_STRUCTURE.md) for usage.

**Configuration**: See [docs/CONFIGURATION.md](docs/CONFIGURATION.md) for detailed environment setup.

**Production Deployment**: See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for production patterns (systemd, Docker, Kubernetes).

**Customization & Advanced Features**: See [docs/CONTRIBUTING.md](docs/CONTRIBUTING.md) for extending the pipeline.

## Architecture

```
Webpages Folder → Watchdog → Kafka → Consumer → Databricks Vector Search Index
```

## Components

### 1. Producer (`producer.py`)
- Monitors `webpages/` folder for HTML file changes using Watchdog
- Publishes events to Kafka topic `webpage-events`
- Event types: ADD, UPDATE, DELETE
- Runs in background: `python3 producer.py > producer.log 2>&1 &`

### 2. Consumer (`consumer.py`)
- Consumes events from Kafka
- Processes webpages based on event type:
  - **ADD**: Chunks HTML content, generates embeddings, and upserts to vector index
  - **UPDATE**: Deletes old vectors and inserts new ones
  - **DELETE**: Removes all vectors for the page
- Direct vector index operations (no intermediate Delta table)

### 3. Databricks Integration (`databricks_modules/`)

#### `vector_db_process.py`
- **`chunk_webpage_content()`**: Splits HTML into chunks using HTMLHeaderTextSplitter and RecursiveCharacterTextSplitter
- **`insert_to_delta_table()`**: Generates embeddings and upserts vectors directly to index
- **`update_page_chunks()`**: Delete + Insert pattern for updating vectors
- **`delete_page_chunks()`**: Removes vectors from index
- **`get_index_vector_search()`**: Gets or creates Databricks Direct Access Vector Search index
- **`sync_index()`**: No-op for direct access indexes (real-time upsert)

## Setup

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

Key packages:
- `kafka-python-ng==2.2.2` (Python 3.13 compatible)
- `watchdog==4.0.0`
- `langchain-text-splitters`
- `bs4`, `beautifulsoup4`, `lxml`
- `databricks-vector-search`
- `openai` (for embedding generation)
- `python-dotenv`

### 2. Configure Environment

**Copy the example configuration:**
```bash
cp .env.example .env
```

**Edit `.env` with your settings:**
```bash
# Required: Databricks credentials
DATABRICKS_HOST=your-workspace.cloud.databricks.com
DATABRICKS_TOKEN=your-access-token
DATABRICKS_BASE_URL=https://your-workspace.cloud.databricks.net/serving-endpoints/

# Optional: Customize these if needed (defaults provided)
VECTOR_SEARCH_ENDPOINT=webpages
VECTOR_INDEX_NAME=ath_catalog.ai_agent.webpage_vectors_index
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=webpage-events
```

**📖 See [CONFIGURATION.md](CONFIGURATION.md) for detailed configuration guide**

### 3. Create Vector Search Endpoint in Databricks
Create a vector search endpoint named `webpages` (or your custom name from `.env`) in your Databricks workspace

### 4. Start Kafka
```bash
docker-compose up -d
```

## Usage

### Start the Pipeline

1. **Start Producer** (monitors webpage changes):
```bash
python3 producer.py > producer.log 2>&1 &
```

2. **Process Events** (run consumer):
```bash
python3 consumer.py
```

### Testing

Use the pre-created test HTML files from the `ToAdd/` directory:

```bash
# Option 1: Move a single test file
mv ToAdd/machine_learning_fundamentals.html webpages/

# Option 2: Move all test files
mv ToAdd/*.html webpages/

# Option 3: Copy instead of move (to reuse later)
cp ToAdd/machine_learning_fundamentals.html webpages/

# Monitor producer logs
tail -f producer.log

# Watch consumer output in the terminal
# You should see: "Successfully inserted X chunks for page_id: machine_learning_fundamentals.html"
```

**Available test files (11 HTML pages):**
- machine_learning_fundamentals.html
- cloud_computing_architecture.html
- cybersecurity_best_practices.html
- data_science_analytics.html
- database_systems_design.html
- devops_continuous_integration.html
- blockchain_technology_applications.html
- internet_of_things_systems.html
- microservices_architecture.html
- software_testing_quality_assurance.html
- web_development_modern_practices.html

## File Structure

```
WebpageVectorDB/
├── .env                    # Configuration (DO NOT COMMIT - create from .env.example)
├── .env.example            # Template configuration
├── producer.py             # File monitor → Kafka publisher
├── consumer.py             # Kafka consumer → Vector DB processor
├── requirements.txt        # Python dependencies
├── docker-compose.yml      # Kafka infrastructure
├── webpages/              # HTML files to monitor (active folder)
│   └── .gitkeep
├── ToAdd/                 # Test HTML files (move to webpages/ for testing)
│   ├── machine_learning_fundamentals.html
│   ├── cloud_computing_architecture.html
│   └── ... (11 test files)
├── databricks_modules/
│   └── vector_db_process.py  # Vector DB operations
├── docs/                  # Documentation
│   ├── QUICKSTART.md          # 5-minute setup guide
│   ├── CONFIGURATION.md       # Detailed configuration guide
│   ├── DEPLOYMENT.md          # Production deployment patterns
│   └── CONTRIBUTING.md        # Customization & advanced features
└── README.md              # This file
```

## Configuration

All configuration is managed via the `.env` file. Key settings:

### Databricks Settings
- **`DATABRICKS_HOST`**: Your Databricks workspace URL
- **`DATABRICKS_TOKEN`**: Personal access token with Vector Search permissions
- **`DATABRICKS_BASE_URL`**: Serving endpoints URL for embeddings

### Vector Search Settings
- **`VECTOR_SEARCH_ENDPOINT`**: Endpoint name (default: `webpages`)
- **`VECTOR_INDEX_NAME`**: Full index name (default: `ath_catalog.ai_agent.webpage_vectors_index`)
- **`EMBEDDING_MODEL`**: Model name (default: `databricks-gte-large-en`)
- **`EMBEDDING_DIMENSION`**: Vector dimension (default: `1024`)

### Kafka Settings
- **`KAFKA_BOOTSTRAP_SERVERS`**: Kafka broker(s) (default: `localhost:9092`)
- **`KAFKA_TOPIC`**: Topic name (default: `webpage-events`)
- **`KAFKA_CONSUMER_GROUP`**: Consumer group (default: `webpage-vector-consumer`)
- **`KAFKA_CONSUMER_TIMEOUT_MS`**: Timeout in milliseconds (default: `5000`)

### File Monitoring Settings
- **`WATCH_DIRECTORY`**: Directory to monitor (default: `./webpages`)
- **`FILE_EXTENSION`**: File extension to watch (default: `.html`)

### Vector Processing Settings
- **`CHUNK_SIZE`**: Max characters per chunk (default: `500`)
- **`CHUNK_OVERLAP`**: Overlap between chunks (default: `50`)

**📖 See [docs/CONFIGURATION.md](docs/CONFIGURATION.md) for detailed configuration guide and security best practices**

## Data Flow

1. **File Change Detected** → Watchdog triggers event handler
2. **Event Published** → Kafka message with action/page_id/content
3. **Event Consumed** → Consumer processes from Kafka topic
4. **Content Chunked** → HTML split into semantic chunks by headers
5. **Embeddings Generated** → OpenAI API creates 1024-dim vectors
6. **Vectors Upserted** → Directly inserted into Databricks Vector Search index

## Vector Search Index Schema

Direct Access Index with schema:
- `page_id` (string): Source HTML filename
- `page_chunck_id` (string): Unique chunk identifier (primary key)
- `content` (string): Chunk text
- `content_embedding` (array<float>): 1024-dimensional vector

## Troubleshooting

### Producer Not Running
```bash
ps aux | grep producer.py
tail producer.log
```

### Kafka Connection Issues
```bash
docker ps  # Check Kafka container
docker-compose logs kafka
```

### Vector Search Errors
- Ensure endpoint `webpages` exists in Databricks workspace
- Verify embedding model endpoint `databricks-gte-large-en` is available
- Check DATABRICKS_TOKEN has permissions for vector search operations
- Ensure DATABRICKS_BASE_URL is correct for embedding API

## Files Overview

### Core Pipeline
- **`producer.py`**: Kafka producer with file monitoring
- **`consumer.py`**: Kafka consumer with Databricks Vector Search integration
- **`docker-compose.yml`**: Kafka infrastructure

### Databricks Modules
- **`databricks_modules/vector_db_process.py`**: Core vector DB operations (chunking, embedding, upsert/delete)

## Performance Notes

- **Chunking**: ~7 chunks for a small test page
- **Embedding**: ~100ms per chunk (databricks-gte-large-en model)
- **Processing**: ~1-2 seconds per event (including embedding generation)
- **Consumer Timeout**: Exits after 5 seconds of inactivity

## Next Steps

1. **Create Vector Search Endpoint** in Databricks workspace (endpoint name: `webpages`)
2. **Add Vector Search Queries** for semantic search
3. **Implement RAG Pipeline** using retrieved chunks
4. **Add Monitoring** for pipeline health
5. **Scale embeddings** with batch processing

## Credits

Built with:
- Apache Kafka (Confluent Platform)
- Databricks Vector Search (Direct Access Index)
- LangChain for text chunking
- Watchdog for file monitoring
- OpenAI-compatible API for embeddings

## Security & Production

**⚠️ Important Security Notes:**
- Never commit `.env` file (already in `.gitignore`)
- Rotate `DATABRICKS_TOKEN` regularly
- Use secrets management in production
- Review [docs/CONFIGURATION.md](docs/CONFIGURATION.md) for security best practices

**For production deployment:**
- See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for detailed deployment guide
- Use systemd services, Docker, or Kubernetes
- Implement monitoring and health checks
- Configure backup and disaster recovery

## License

This project is provided as-is for educational and production use.
