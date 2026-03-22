#!/usr/bin/env python3
"""
Simple Kafka consumer to view webpage events
"""

import json
import sys
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configuration
KAFKA_SERVERS = ['localhost:9092']
TOPIC = 'webpage-events'

def main():
    """Consume and display messages from Kafka."""
    print("📨 Reading messages from Kafka topic:", TOPIC)
    print("=" * 60)
    
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_SERVERS,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            consumer_timeout_ms=3000,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        message_count = 0
        for message in consumer:
            message_count += 1
            data = message.value
            
            # Color coding
            action_colors = {
                'ADD': '\033[92m',      # Green
                'UPDATE': '\033[93m',   # Yellow
                'DELETE': '\033[91m'    # Red
            }
            reset = '\033[0m'
            
            action = data.get('action', 'UNKNOWN')
            page_id = data.get('page_id', 'N/A')
            content = data.get('content')
            
            color = action_colors.get(action, '')
            
            print(f"\n{color}[{action}]{reset} Page: {page_id}")
            print(f"  Partition: {message.partition}, Offset: {message.offset}")
            
            if content:
                # Truncate content for display
                preview = content[:100].replace('\n', ' ')
                if len(content) > 100:
                    preview += "..."
                print(f"  Content: {preview}")
            else:
                print(f"  Content: {content}")
        
        print("\n" + "=" * 60)
        print(f"Total messages: {message_count}")
        
        consumer.close()
        
    except KafkaError as e:
        print(f"❌ Kafka error: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"❌ Error: {e}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
