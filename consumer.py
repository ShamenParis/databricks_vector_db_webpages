#!/usr/bin/env python3
"""Kafka consumer for webpage events - processes and syncs to Databricks Vector Search"""

from kafka import KafkaConsumer
import json
import sys
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Add databricks_modules to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'databricks_modules'))

from vector_db_process import (
    insert_to_delta_table,
    delete_page_chunks,
    update_page_chunks
)

# Configuration from environment variables
TOPIC = os.getenv('KAFKA_TOPIC', 'webpage-events')
KAFKA_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(',')
CONSUMER_GROUP = os.getenv('KAFKA_CONSUMER_GROUP', 'webpage-vector-consumer')
CONSUMER_TIMEOUT_MS = int(os.getenv('KAFKA_CONSUMER_TIMEOUT_MS', '5000'))

def process_event(event):
    """Process a single webpage event"""
    action = event.get('action')
    page_id = event.get('page_id')
    content = event.get('content', '')
    
    print(f"\n{'='*60}")
    print(f"📥 Processing event: {action.upper()} - {page_id}")
    print(f"{'='*60}")
    
    try:
        # Execute appropriate action (vectors are upserted in real-time)
        if action == 'ADD':
            insert_to_delta_table(page_id, content)
        elif action == 'DELETE':
            delete_page_chunks(page_id)
        elif action == 'UPDATE':
            update_page_chunks(page_id, content)
        else:
            print(f"⚠️ Unknown action: {action}")
            return False
        
        print(f"✅ Successfully processed {action} for {page_id}")
        return True
            
    except Exception as e:
        print(f"❌ Error processing event: {e}")
        return False

def main():
    """Main consumer loop"""
    print("🚀 Starting Webpage Vector Database Consumer...")
    print(f"📡 Connecting to Kafka at {KAFKA_SERVERS}")
    print(f"📌 Subscribing to topic: {TOPIC}")
    print(f"{'='*60}\n")
    
    print("ℹ️ Using direct access index - vectors are upserted in real-time")
    
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_SERVERS,
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        print("\n✅ Connected to Kafka successfully!")
        print("👂 Listening for webpage events...\n")
        
        events_processed = 0
        events_failed = 0
        
        for message in consumer:
            event = message.value
            
            if process_event(event):
                events_processed += 1
                consumer.commit()  # Commit offset after successful processing
            else:
                events_failed += 1
            
            print(f"\n📊 Stats: Processed={events_processed}, Failed={events_failed}")
        
        print("\n⏱️ Consumer timeout reached (no new messages)")
        print(f"✅ Final Stats: Processed={events_processed}, Failed={events_failed}")
        
    except KeyboardInterrupt:
        print("\n\n⚠️ Consumer interrupted by user")
    except Exception as e:
        print(f"\n❌ Consumer error: {e}")
    finally:
        print("\n👋 Shutting down consumer...")

if __name__ == "__main__":
    main()
