#!/usr/bin/env python3
"""
HTML File Monitor & Kafka Producer
Monitors a local directory for HTML file changes and produces events to Kafka.
"""

import os
import json
import time
import logging
from pathlib import Path
from typing import Optional
from dotenv import load_dotenv

from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler, FileSystemEvent
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Load environment variables
load_dotenv()

# Configuration from environment variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(',')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'webpage-events')
WATCH_DIRECTORY = os.getenv('WATCH_DIRECTORY', './webpages')
FILE_EXTENSION = os.getenv('FILE_EXTENSION', '.html')

# Logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class HTMLFileEventHandler(FileSystemEventHandler):
    """Handles file system events for HTML files."""
    
    def __init__(self, producer: KafkaProducer, topic: str):
        """
        Initialize the event handler.
        
        Args:
            producer: Kafka producer instance
            topic: Kafka topic name
        """
        self.producer = producer
        self.topic = topic
        super().__init__()
    
    def _is_html_file(self, path: str) -> bool:
        """Check if the file is an HTML file."""
        return path.endswith(FILE_EXTENSION)
    
    def _get_page_id(self, path: str) -> str:
        """Extract page ID (filename) from the file path."""
        return os.path.basename(path)
    
    def _read_html_content(self, path: str) -> Optional[str]:
        """
        Read HTML file content.
        
        Args:
            path: File path
            
        Returns:
            File content as string, or None if read fails
        """
        try:
            with open(path, 'r', encoding='utf-8') as f:
                return f.read()
        except Exception as e:
            logger.error(f"Error reading file {path}: {e}")
            return None
    
    def _send_to_kafka(self, message: dict):
        """
        Send message to Kafka topic.
        
        Args:
            message: Dictionary containing the event data
        """
        try:
            # Serialize message to JSON
            message_bytes = json.dumps(message).encode('utf-8')
            
            # Send to Kafka
            future = self.producer.send(self.topic, message_bytes)
            
            # Wait for confirmation (optional, for reliability)
            record_metadata = future.get(timeout=10)
            
            logger.info(
                f"Message sent successfully: {message['action']} - {message['page_id']} "
                f"(Topic: {record_metadata.topic}, Partition: {record_metadata.partition}, "
                f"Offset: {record_metadata.offset})"
            )
        except KafkaError as e:
            logger.error(f"Failed to send message to Kafka: {e}")
        except Exception as e:
            logger.error(f"Unexpected error sending message: {e}")
    
    def on_created(self, event: FileSystemEvent):
        """Handle file creation events."""
        if event.is_directory or not self._is_html_file(event.src_path):
            return
        
        logger.info(f"File created: {event.src_path}")
        
        # Read content
        content = self._read_html_content(event.src_path)
        if content is None:
            return
        
        # Create and send message
        message = {
            "action": "ADD",
            "page_id": self._get_page_id(event.src_path),
            "content": content
        }
        self._send_to_kafka(message)
    
    def on_modified(self, event: FileSystemEvent):
        """Handle file modification events."""
        if event.is_directory or not self._is_html_file(event.src_path):
            return
        
        logger.info(f"File modified: {event.src_path}")
        
        # Read updated content
        content = self._read_html_content(event.src_path)
        if content is None:
            return
        
        # Create and send message
        message = {
            "action": "UPDATE",
            "page_id": self._get_page_id(event.src_path),
            "content": content
        }
        self._send_to_kafka(message)
    
    def on_deleted(self, event: FileSystemEvent):
        """Handle file deletion events."""
        if event.is_directory or not self._is_html_file(event.src_path):
            return
        
        logger.info(f"File deleted: {event.src_path}")
        
        # Create and send message (no content for deletion)
        message = {
            "action": "DELETE",
            "page_id": self._get_page_id(event.src_path),
            "content": None
        }
        self._send_to_kafka(message)


def create_kafka_producer() -> KafkaProducer:
    """
    Create and configure Kafka producer.
    
    Returns:
        Configured KafkaProducer instance
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        # Reliability settings
        acks='all',  # Wait for all replicas to acknowledge
        retries=3,
        max_in_flight_requests_per_connection=1,
        # Performance settings
        compression_type='gzip',
        linger_ms=10,
        batch_size=16384
    )


def ensure_directory_exists(directory: str):
    """
    Ensure the watch directory exists.
    
    Args:
        directory: Directory path to create if it doesn't exist
    """
    Path(directory).mkdir(parents=True, exist_ok=True)
    logger.info(f"Watch directory ready: {directory}")


def main():
    """Main entry point for the producer."""
    logger.info("Starting HTML File Monitor & Kafka Producer")
    
    # Ensure watch directory exists
    ensure_directory_exists(WATCH_DIRECTORY)
    
    # Wait for Kafka to be ready
    logger.info("Connecting to Kafka...")
    max_retries = 30
    retry_delay = 2
    
    for attempt in range(max_retries):
        try:
            producer = create_kafka_producer()
            logger.info("Successfully connected to Kafka")
            break
        except Exception as e:
            if attempt < max_retries - 1:
                logger.warning(
                    f"Kafka not ready (attempt {attempt + 1}/{max_retries}). "
                    f"Retrying in {retry_delay}s... Error: {e}"
                )
                time.sleep(retry_delay)
            else:
                logger.error("Failed to connect to Kafka after maximum retries")
                raise
    
    # Set up file system observer
    event_handler = HTMLFileEventHandler(producer, KAFKA_TOPIC)
    observer = Observer()
    observer.schedule(event_handler, WATCH_DIRECTORY, recursive=False)
    
    # Start monitoring
    observer.start()
    logger.info(f"Monitoring directory: {os.path.abspath(WATCH_DIRECTORY)}")
    logger.info(f"Publishing to Kafka topic: {KAFKA_TOPIC}")
    logger.info("Press Ctrl+C to stop")
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        observer.stop()
        producer.close()
    
    observer.join()
    logger.info("Producer stopped")


if __name__ == "__main__":
    main()
