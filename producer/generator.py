#!/usr/bin/env python3
"""
RisingWave CDC Demo - Data Generator
Produces customers and orders messages to Kafka topics with configurable rate.
"""

import argparse
import json
import random
import time
from datetime import datetime
from confluent_kafka import Producer
from confluent_kafka import KafkaError, KafkaException

# Sample data pools
FIRST_NAMES = ["John", "Jane", "Michael", "Emily", "David", "Sarah", "Robert", "Lisa", "James", "Maria"]
LAST_NAMES = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez"]
PRODUCTS = ["laptop", "phone", "tablet", "monitor", "keyboard", "mouse", "headphones", "camera", "speaker", "charger"]

class DataGenerator:
    def __init__(self, bootstrap_servers="localhost:9092"):
        # Confluent Kafka Producer configuration
        conf = {
            'bootstrap.servers': bootstrap_servers,
            'acks': 'all',
            'retries': 3,
            'compression.type': 'snappy',
            'linger.ms': 10,  # Batch messages for better throughput
        }
        self.producer = Producer(conf)
        self.customer_pool = []
        self.next_customer_id = 1
        self.next_order_id = 1
        self.delivery_errors = 0
        
    def generate_customer(self):
        """Generate a customer record"""
        cus_id = f"CUS{self.next_customer_id:06d}"
        self.next_customer_id += 1
        
        customer = {
            "cus_id": cus_id,
            "name": f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}",
            "phone": f"+1-{random.randint(200,999)}-{random.randint(100,999)}-{random.randint(1000,9999)}",
            "event_time": datetime.utcnow().isoformat() + "Z"
        }
        self.customer_pool.append(cus_id)
        return cus_id, customer
    
    def generate_order(self):
        """Generate an order record"""
        if not self.customer_pool:
            # Generate initial customers if pool is empty
            for _ in range(10):
                cus_id, customer = self.generate_customer()
                self.send_message('customers', cus_id, customer)
        
        ord_id = f"ORD{self.next_order_id:08d}"
        self.next_order_id += 1
        cus_id = random.choice(self.customer_pool)
        
        order = {
            "ord_id": ord_id,
            "cus_id": cus_id,
            "product_id": f"PROD{random.randint(1, len(PRODUCTS)):03d}",
            "quantity": random.randint(1, 5),
            "amount": round(random.uniform(10.0, 1000.0), 2),
            "producer_ts_ms": int(time.time() * 1000),
            "event_time": datetime.utcnow().isoformat() + "Z"
        }
        return cus_id, order
    
    def delivery_callback(self, err, msg):
        """Callback for message delivery reports"""
        if err is not None:
            self.delivery_errors += 1
            print(f"Message delivery failed: {err}")
        # Successful delivery is silent to avoid flooding output
    
    def send_message(self, topic, key, message):
        """Send message to Kafka topic"""
        try:
            # Serialize message to JSON
            value = json.dumps(message).encode('utf-8')
            key_bytes = key.encode('utf-8') if key else None
            
            # Produce message asynchronously
            self.producer.produce(
                topic=topic,
                key=key_bytes,
                value=value,
                callback=self.delivery_callback
            )
            
            # Poll to handle delivery callbacks
            self.producer.poll(0)
            return True
        except BufferError:
            # Buffer is full, wait for messages to be delivered
            print(f"Buffer full, waiting...")
            self.producer.flush()
            return False
        except Exception as e:
            print(f"Error sending message to {topic}: {e}")
            return False
    
    def run(self, rate=10, duration=60, customer_ratio=0.1):
        """
        Run data generation
        
        Args:
            rate: Messages per second
            duration: Duration in seconds
            customer_ratio: Ratio of customer messages (0.1 = 10% customers, 90% orders)
        """
        print(f"Starting data generation: {rate} msg/s for {duration}s")
        print(f"Customer ratio: {customer_ratio:.1%}")
        
        interval = 1.0 / rate
        start_time = time.time()
        end_time = start_time + duration
        message_count = 0
        customer_count = 0
        order_count = 0
        
        while time.time() < end_time:
            loop_start = time.time()
            
            # Decide whether to generate customer or order
            if random.random() < customer_ratio or len(self.customer_pool) < 10:
                # Generate customer
                cus_id, customer = self.generate_customer()
                if self.send_message('customers', cus_id, customer):
                    customer_count += 1
                    message_count += 1
            else:
                # Generate order
                cus_id, order = self.generate_order()
                if self.send_message('orders', cus_id, order):
                    order_count += 1
                    message_count += 1
            
            # Status update every 100 messages
            if message_count % 100 == 0:
                elapsed = time.time() - start_time
                actual_rate = message_count / elapsed if elapsed > 0 else 0
                print(f"Progress: {message_count} msgs ({customer_count} customers, {order_count} orders) | "
                      f"Actual rate: {actual_rate:.1f} msg/s")
            
            # Sleep to maintain target rate
            elapsed = time.time() - loop_start
            sleep_time = interval - elapsed
            if sleep_time > 0:
                time.sleep(sleep_time)
        
        # Final flush - wait for all messages to be delivered
        print("\nFlushing remaining messages...")
        remaining = self.producer.flush(timeout=10)
        
        total_time = time.time() - start_time
        actual_rate = message_count / total_time if total_time > 0 else 0
        
        print(f"\n=== Generation Complete ===")
        print(f"Total messages: {message_count}")
        print(f"Customers: {customer_count}")
        print(f"Orders: {order_count}")
        print(f"Duration: {total_time:.2f}s")
        print(f"Average rate: {actual_rate:.2f} msg/s")
        if remaining > 0:
            print(f"Warning: {remaining} messages still in queue")
        if self.delivery_errors > 0:
            print(f"Delivery errors: {self.delivery_errors}")
        
    def close(self):
        """Close producer connection"""
        # Flush any remaining messages before closing
        self.producer.flush()
        # No explicit close needed for confluent_kafka Producer

def main():
    parser = argparse.ArgumentParser(description="RisingWave CDC Demo Data Generator")
    parser.add_argument("--rate", type=int, default=10, 
                        help="Messages per second (default: 10)")
    parser.add_argument("--duration", type=int, default=60,
                        help="Duration in seconds (default: 60)")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092",
                        help="Kafka bootstrap servers (default: localhost:9092)")
    parser.add_argument("--customer-ratio", type=float, default=0.1,
                        help="Ratio of customer messages (default: 0.1)")
    
    args = parser.parse_args()
    
    generator = DataGenerator(bootstrap_servers=args.bootstrap_servers)
    
    try:
        generator.run(
            rate=args.rate,
            duration=args.duration,
            customer_ratio=args.customer_ratio
        )
    except KeyboardInterrupt:
        print("\nStopping generator...")
    finally:
        generator.close()

if __name__ == "__main__":
    main()
