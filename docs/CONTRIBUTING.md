# Contributing Guide

## Customization

### Changing File Types

Monitor different file types by updating `.env`:

```bash
# Monitor Markdown files instead of HTML
FILE_EXTENSION=.md

# Monitor multiple extensions (requires code change)
# See producer.py and add additional FileSystemEventHandler patterns
```

### Custom Chunking Strategy

Edit `databricks_modules/vector_db_process.py`:

```python
def chunk_webpage_content(content, page_id):
    # Option 1: Simple character-based splitting
    chunk_size = int(os.getenv('CHUNK_SIZE', '500'))
    chunks = [content[i:i+chunk_size] for i in range(0, len(content), chunk_size)]
    
    # Option 2: Sentence-based splitting
    from langchain_text_splitters import RecursiveCharacterTextSplitter
    splitter = RecursiveCharacterTextSplitter(
        chunk_size=chunk_size,
        chunk_overlap=int(os.getenv('CHUNK_OVERLAP', '50')),
        separators=["\n\n", "\n", ". ", " ", ""]
    )
    
    # Option 3: Custom logic
    # Your custom chunking implementation here
```

### Different Embedding Models

Update `.env` with your model:

```bash
# OpenAI
EMBEDDING_MODEL=text-embedding-3-small
EMBEDDING_DIMENSION=1536
DATABRICKS_BASE_URL=https://api.openai.com/v1/

# Azure OpenAI
EMBEDDING_MODEL=text-embedding-ada-002
EMBEDDING_DIMENSION=1536
DATABRICKS_BASE_URL=https://your-resource.openai.azure.com/openai/deployments/

# Custom Databricks model
EMBEDDING_MODEL=your-custom-model
EMBEDDING_DIMENSION=768
```

**Note**: You'll need to update the OpenAI client initialization in `vector_db_process.py` if switching to non-Databricks endpoints.

### Adding Metadata

Enhance chunks with custom metadata in `vector_db_process.py`:

```python
def chunk_webpage_content(content, page_id):
    # ... existing chunking code ...
    
    for idx, chunk_text in enumerate(chunks):
        chunk = {
            "page_id": page_id,
            "page_chunck_id": f"{page_id}_{idx}",
            "content": chunk_text,
            
            # Add custom metadata
            "created_at": datetime.now().isoformat(),
            "language": detect_language(chunk_text),
            "word_count": len(chunk_text.split()),
            "source_url": extract_url_from_html(content),
            "author": extract_author(content),
            "tags": extract_tags(content)
        }
        result.append(chunk)
```

**Important**: Update your Vector Search index schema to include these fields.

### Batch Processing

For initial bulk indexing, create `batch_processor.py`:

```python
import os
import glob
from databricks_modules.vector_db_process import insert_to_delta_table

def batch_process_directory(directory):
    """Process all HTML files in directory"""
    html_files = glob.glob(f"{directory}/**/*.html", recursive=True)
    
    for file_path in html_files:
        with open(file_path, 'r', encoding='utf-8') as f:
            content = f.read()
        
        page_id = os.path.basename(file_path)
        print(f"Processing {page_id}...")
        
        insert_to_delta_table(page_id, content)
        print(f"✅ Completed {page_id}")

if __name__ == "__main__":
    batch_process_directory("./webpages")
```

Run with: `python3 batch_processor.py`

### Multiple Kafka Topics

Process different file types to different topics:

**producer.py:**
```python
# Route by file type
def on_created(self, event):
    if event.src_path.endswith('.html'):
        topic = "webpage-html-events"
    elif event.src_path.endswith('.pdf'):
        topic = "webpage-pdf-events"
    elif event.src_path.endswith('.md'):
        topic = "webpage-markdown-events"
    
    # Send to appropriate topic
    self.producer.send(topic, message)
```

**Launch multiple consumers:**
```bash
# Terminal 1: HTML consumer
KAFKA_TOPIC=webpage-html-events python3 consumer.py

# Terminal 2: PDF consumer
KAFKA_TOPIC=webpage-pdf-events python3 consumer_pdf.py

# Terminal 3: Markdown consumer
KAFKA_TOPIC=webpage-markdown-events python3 consumer_md.py
```

## Advanced Features

### Content Filtering

Filter content before indexing in `vector_db_process.py`:

```python
def should_index_page(content, page_id):
    """Decide if page should be indexed"""
    # Skip test pages
    if "test" in page_id.lower():
        return False
    
    # Skip short content
    if len(content) < 100:
        return False
    
    # Skip specific patterns
    if "do not index" in content.lower():
        return False
    
    return True

def insert_to_delta_table(page_id, content):
    if not should_index_page(content, page_id):
        print(f"⏭️  Skipping {page_id} (filtered)")
        return
    
    # ... rest of indexing logic ...
```

### Error Recovery

Add retry logic in `consumer.py`:

```python
from tenacity import retry, stop_after_attempt, wait_exponential

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10)
)
def process_event_with_retry(event_data):
    """Process event with exponential backoff retry"""
    return process_event(event_data)

# In consumer loop
try:
    process_event_with_retry(event_data)
except Exception as e:
    # Log to dead letter queue
    with open("failed_events.json", "a") as f:
        json.dump(event_data, f)
        f.write("\n")
```

### Monitoring & Metrics

Add Prometheus metrics:

```python
from prometheus_client import Counter, Histogram, start_http_server

# Metrics
pages_processed = Counter('pages_processed_total', 'Total pages processed')
processing_duration = Histogram('processing_duration_seconds', 'Processing duration')
embedding_errors = Counter('embedding_errors_total', 'Total embedding errors')

# In consumer.py
start_http_server(8000)  # Metrics endpoint on :8000/metrics

def process_event(event_data):
    with processing_duration.time():
        # ... processing logic ...
        pages_processed.inc()
```

View metrics: `curl http://localhost:8000/metrics`

### Health Checks

Add health check endpoints:

```python
from flask import Flask, jsonify
import threading

app = Flask(__name__)

@app.route('/health')
def health_check():
    return jsonify({
        "status": "healthy",
        "kafka_connected": check_kafka_connection(),
        "databricks_connected": check_databricks_connection(),
        "last_processed": last_processed_timestamp
    })

# Run in background thread
threading.Thread(target=lambda: app.run(host='0.0.0.0', port=8080)).start()
```

## Testing

### Unit Tests

```bash
# Test chunking
python3 -c "
from databricks_modules.vector_db_process import chunk_webpage_content
chunks = chunk_webpage_content('<html><h1>Test</h1><p>Content</p></html>', 'test.html')
print(f'Chunks: {len(chunks)}')
"

# Test Kafka connection
python3 -c "
from kafka import KafkaProducer
producer = KafkaProducer(bootstrap_servers=['localhost:9092'])
producer.send('webpage-events', b'test')
print('Kafka OK')
"
```

### Integration Tests

Create `test_integration.py`:

```python
import time
import json
from kafka import KafkaProducer, KafkaConsumer

def test_end_to_end():
    # 1. Create test file
    with open("webpages/test_integration.html", "w") as f:
        f.write("<html><h1>Test</h1><p>Integration test content</p></html>")
    
    # 2. Wait for producer to detect (few seconds)
    time.sleep(3)
    
    # 3. Check Kafka for message
    consumer = KafkaConsumer('webpage-events', bootstrap_servers=['localhost:9092'])
    messages = list(consumer.poll(timeout_ms=5000).values())
    
    assert len(messages) > 0, "No messages found in Kafka"
    print("✅ Test passed: File detected and published to Kafka")

if __name__ == "__main__":
    test_end_to_end()
```

## Performance Tuning

### Producer Throttling

Prevent overwhelming Kafka:

```python
import time
from collections import defaultdict

class RateLimitedEventHandler(FileSystemEventHandler):
    def __init__(self, producer):
        self.producer = producer
        self.last_event_time = defaultdict(float)
        self.min_interval = 1.0  # Minimum 1 second between events
    
    def on_modified(self, event):
        now = time.time()
        if now - self.last_event_time[event.src_path] < self.min_interval:
            print(f"⏸️  Throttling {event.src_path}")
            return
        
        self.last_event_time[event.src_path] = now
        # ... send to Kafka ...
```

### Parallel Consumer Processing

Process multiple partitions in parallel:

```python
from concurrent.futures import ThreadPoolExecutor

def parallel_consumer():
    consumer = KafkaConsumer(
        'webpage-events',
        bootstrap_servers=['localhost:9092'],
        consumer_group='webpage-vector-consumer'
    )
    
    with ThreadPoolExecutor(max_workers=4) as executor:
        for message in consumer:
            executor.submit(process_event, json.loads(message.value))
```

### Batch Embedding Generation

Generate embeddings in batches:

```python
def generate_embeddings_batch(texts):
    """Generate embeddings for multiple texts at once"""
    response = embedding_client.embeddings.create(
        input=texts,  # List of texts
        model=EMBEDDING_MODEL
    )
    return [item.embedding for item in response.data]

def insert_to_delta_table(page_id, content):
    chunks = chunk_webpage_content(content, page_id)
    
    # Get all chunk texts
    chunk_texts = [chunk['content'] for chunk in chunks]
    
    # Generate all embeddings at once (faster than one-by-one)
    embeddings = generate_embeddings_batch(chunk_texts)
    
    # Assign embeddings to chunks
    for chunk, embedding in zip(chunks, embeddings):
        chunk['content_embedding'] = embedding
    
    # Upsert all chunks
    vs_client.upsert(chunks)
```

## Troubleshooting Tips

### Enable Debug Logging

```python
import logging
logging.basicConfig(level=logging.DEBUG)

# In producer.py or consumer.py
logger = logging.getLogger(__name__)
logger.debug(f"Processing event: {event_data}")
```

### Kafka Message Inspection

```bash
# Install kafkacat (kcat)
brew install kcat  # macOS
apt install kafkacat  # Ubuntu

# View messages in topic
kcat -C -b localhost:9092 -t webpage-events -o beginning

# View topic metadata
kcat -L -b localhost:9092
```

### Vector Index Inspection

Query your index in Databricks:

```sql
-- Count vectors
SELECT COUNT(*) FROM ath_catalog.ai_agent.webpage_vectors_index;

-- View sample
SELECT page_id, page_chunck_id, LEFT(content, 100) as preview 
FROM ath_catalog.ai_agent.webpage_vectors_index 
LIMIT 10;

-- Find page
SELECT * FROM ath_catalog.ai_agent.webpage_vectors_index 
WHERE page_id = 'test.html';
```

## Getting Help

- **Configuration issues**: See [CONFIGURATION.md](CONFIGURATION.md)
- **Production deployment**: See [DEPLOYMENT.md](DEPLOYMENT.md)
- **Quick start**: See [QUICKSTART.md](QUICKSTART.md)
- **Architecture details**: See [../README.md](../README.md)

## Contributing Code

1. Fork the repository
2. Create feature branch: `git checkout -b feature/amazing-feature`
3. Test your changes thoroughly
4. Update documentation
5. Commit: `git commit -m 'Add amazing feature'`
6. Push: `git push origin feature/amazing-feature`
7. Open Pull Request

## Best Practices

- ✅ Keep `.env` out of version control
- ✅ Test changes with small files first
- ✅ Monitor Kafka disk usage (`docker-compose logs kafka`)
- ✅ Use descriptive commit messages
- ✅ Document new configuration options
- ✅ Add error handling for new features
- ✅ Update relevant documentation files
