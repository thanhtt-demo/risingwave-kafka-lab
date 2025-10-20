#!/usr/bin/env python3
"""
RisingWave CDC Demo - Latency and Performance Measurement
Measures end-to-end latency and query performance.
"""

import argparse
import psycopg2
import time
import statistics
from datetime import datetime

class BenchmarkRunner:
    def __init__(self, host="localhost", port=4566, database="dev", user="root"):
        self.conn_params = {
            "host": host,
            "port": port,
            "database": database,
            "user": user
        }
        self.conn = None
        
    def connect(self):
        """Connect to RisingWave via PostgreSQL protocol"""
        try:
            self.conn = psycopg2.connect(**self.conn_params)
            print(f"Connected to RisingWave at {self.conn_params[''host'']}:{self.conn_params[''port'']}")
            return True
        except Exception as e:
            print(f"Connection error: {e}")
            return False
    
    def execute_query(self, query):
        """Execute a query and return results"""
        cursor = self.conn.cursor()
        cursor.execute(query)
        return cursor.fetchall()
    
    def measure_query_performance(self, query, iterations=10):
        """Measure query execution time"""
        latencies = []
        
        for i in range(iterations):
            start = time.time()
            try:
                self.execute_query(query)
                elapsed = (time.time() - start) * 1000  # Convert to ms
                latencies.append(elapsed)
            except Exception as e:
                print(f"Query error: {e}")
                continue
            
            if i < iterations - 1:
                time.sleep(0.1)  # Small delay between queries
        
        if not latencies:
            return None
        
        return {
            "min": min(latencies),
            "max": max(latencies),
            "avg": statistics.mean(latencies),
            "median": statistics.median(latencies),
            "p95": sorted(latencies)[int(len(latencies) * 0.95)] if len(latencies) > 1 else latencies[0]
        }
    
    def measure_data_freshness(self):
        """Measure how fresh the data is (latest event vs current time)"""
        query = """
        SELECT 
            MAX(order_time) AS latest_order,
            NOW() AS current_time,
            EXTRACT(EPOCH FROM (NOW() - MAX(order_time))) AS seconds_behind
        FROM orders_with_customers
        """
        try:
            result = self.execute_query(query)
            if result and result[0]:
                latest_order, current_time, seconds_behind = result[0]
                return {
                    "latest_order": latest_order,
                    "current_time": current_time,
                    "seconds_behind": float(seconds_behind) if seconds_behind else None
                }
        except Exception as e:
            print(f"Freshness measurement error: {e}")
        return None
    
    def get_stats(self):
        """Get current global statistics"""
        query = "SELECT * FROM global_stats"
        try:
            result = self.execute_query(query)
            if result and result[0]:
                total_orders, total_revenue, avg_order_value, unique_customers = result[0]
                return {
                    "total_orders": int(total_orders) if total_orders else 0,
                    "total_revenue": float(total_revenue) if total_revenue else 0.0,
                    "avg_order_value": float(avg_order_value) if avg_order_value else 0.0,
                    "unique_customers": int(unique_customers) if unique_customers else 0
                }
        except Exception as e:
            print(f"Stats query error: {e}")
        return None
    
    def run_benchmark(self, iterations=10):
        """Run comprehensive benchmark"""
        print("\n=== RisingWave Performance Benchmark ===\n")
        
        # Query 1: Global stats
        print("1. Global Statistics Query Performance")
        query1 = "SELECT * FROM global_stats"
        perf1 = self.measure_query_performance(query1, iterations)
        if perf1:
            print(f"   Min: {perf1[''min'']:.2f}ms | Avg: {perf1[''avg'']:.2f}ms | "
                  f"Median: {perf1[''median'']:.2f}ms | P95: {perf1[''p95'']:.2f}ms | Max: {perf1[''max'']:.2f}ms")
        
        # Query 2: Top customers
        print("\n2. Top 10 Customers Query Performance")
        query2 = "SELECT * FROM customer_order_stats ORDER BY total_revenue DESC LIMIT 10"
        perf2 = self.measure_query_performance(query2, iterations)
        if perf2:
            print(f"   Min: {perf2[''min'']:.2f}ms | Avg: {perf2[''avg'']:.2f}ms | "
                  f"Median: {perf2[''median'']:.2f}ms | P95: {perf2[''p95'']:.2f}ms | Max: {perf2[''max'']:.2f}ms")
        
        # Query 3: Recent orders with join
        print("\n3. Recent Orders with Customer Info Query Performance")
        query3 = "SELECT * FROM orders_with_customers ORDER BY order_time DESC LIMIT 20"
        perf3 = self.measure_query_performance(query3, iterations)
        if perf3:
            print(f"   Min: {perf3[''min'']:.2f}ms | Avg: {perf3[''avg'']:.2f}ms | "
                  f"Median: {perf3[''median'']:.2f}ms | P95: {perf3[''p95'']:.2f}ms | Max: {perf3[''max'']:.2f}ms")
        
        # Data freshness
        print("\n4. Data Freshness")
        freshness = self.measure_data_freshness()
        if freshness:
            print(f"   Latest order: {freshness[''latest_order'']}")
            print(f"   Current time: {freshness[''current_time'']}")
            if freshness[''seconds_behind''] is not None:
                print(f"   Lag: {freshness[''seconds_behind'']:.2f} seconds")
        
        # Current statistics
        print("\n5. Current Statistics")
        stats = self.get_stats()
        if stats:
            print(f"   Total orders: {stats[''total_orders'']}")
            print(f"   Total revenue: ${stats[''total_revenue'']:.2f}")
            print(f"   Avg order value: ${stats[''avg_order_value'']:.2f}")
            print(f"   Unique customers: {stats[''unique_customers'']}")
        
        print("\n=== Benchmark Complete ===\n")
        
        return {
            "global_stats_query": perf1,
            "top_customers_query": perf2,
            "recent_orders_query": perf3,
            "freshness": freshness,
            "current_stats": stats
        }
    
    def close(self):
        """Close database connection"""
        if self.conn:
            self.conn.close()

def main():
    parser = argparse.ArgumentParser(description="RisingWave Performance Benchmark")
    parser.add_argument("--host", type=str, default="localhost",
                        help="RisingWave host (default: localhost)")
    parser.add_argument("--port", type=int, default=4566,
                        help="RisingWave port (default: 4566)")
    parser.add_argument("--iterations", type=int, default=10,
                        help="Number of iterations per query (default: 10)")
    
    args = parser.parse_args()
    
    benchmark = BenchmarkRunner(host=args.host, port=args.port)
    
    if not benchmark.connect():
        print("Failed to connect to RisingWave")
        return
    
    try:
        benchmark.run_benchmark(iterations=args.iterations)
    except KeyboardInterrupt:
        print("\nBenchmark interrupted")
    finally:
        benchmark.close()

if __name__ == "__main__":
    main()
