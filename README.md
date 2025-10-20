# RisingWave CDC Pipeline Demo

Real-time CDC (Change Data Capture) pipeline demo using RisingWave, Kafka, and materialized views.

##  Overview

This demo showcases:
- **Kafka-based CDC pipeline** with 2 topics (customers, orders)
- **RisingWave materialized views** for real-time joins and aggregations
- **Configurable load testing** at 10, 100, and 1000 messages/second
- **Performance benchmarks** measuring latency, throughput, and query performance
- **Optional Grafana dashboard** for real-time visualization

##  Architecture

```
Python Generator  Kafka (customers + orders topics)
                      
                 RisingWave
                      
            Materialized Views (Join + Aggregate)
                      
              Query Results + Metrics
```

### Components

- **Kafka (KRaft)**: Message broker with 2 topics
- **RisingWave**: Streaming database with PostgreSQL-compatible interface
- **Python Generator**: Configurable data producer
- **Benchmark Tools**: Performance measurement scripts
- **Grafana** (optional): Real-time visualization

##  Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- psql client (optional, for manual queries)

### 1. Start Infrastructure

```powershell
# Start Kafka + RisingWave
docker-compose up -d

# Wait for services to be healthy (~30 seconds)
docker-compose ps

# Optional: Start with Grafana
docker-compose --profile monitoring up -d
```

### 2. Install Python Dependencies

```powershell
pip install -r requirements.txt
```

### 3. Create Schema and Materialized Views

```powershell
# Using Python script (recommended for PowerShell)
python sql/execute_sql.py sql/schema_and_mv.sql

# Alternative: If you have psql installed locally
psql -h localhost -p 4566 -d dev -U root -f sql/schema_and_mv.sql
```

### 4. Generate Data

```powershell
# Low rate: 10 msg/s for 60 seconds
python producer/generator.py --rate 10 --duration 60

# Medium rate: 100 msg/s
python producer/generator.py --rate 100 --duration 60

# High rate: 1000 msg/s
python producer/generator.py --rate 1000 --duration 60
```

### 5. Run Benchmarks

```powershell
# Measure query performance and data freshness
python bench/measure_latency.py --iterations 10
```

### 6. Query Results

```powershell
# Connect to RisingWave
psql -h localhost -p 4566 -d dev -U root

# Sample queries:
SELECT * FROM global_stats;
SELECT * FROM customer_order_stats ORDER BY total_revenue DESC LIMIT 10;
SELECT * FROM orders_with_customers ORDER BY order_time DESC LIMIT 20;
```

##  Benchmark Scenarios

### Scenario 1: Low Load (10 msg/s)
- **Duration**: 60 seconds
- **Expected**: Sub-second latency, stable throughput
- **Use case**: Baseline performance

### Scenario 2: Medium Load (100 msg/s)
- **Duration**: 60 seconds
- **Expected**: Latency increases slightly, throughput scales
- **Use case**: Typical production load

### Scenario 3: High Load (1000 msg/s)
- **Duration**: 60 seconds
- **Expected**: RisingWave stability under stress
- **Use case**: Peak load handling

##  Metrics Collected

1. **Latency**: End-to-end time from Kafka produce to MV update
2. **Throughput**: Messages processed per second
3. **Query Performance**: 
   - Global stats query time
   - Top customers query time
   - Recent orders with join query time
4. **Data Freshness**: Time lag between latest event and current time

##  Project Structure

```
.
 docker-compose.yml          # Infrastructure definition
 requirements.txt            # Python dependencies
 producer/
    generator.py           # Data generator with configurable rate
 sql/
    schema_and_mv.sql      # RisingWave schema and materialized views
 bench/
    measure_latency.py     # Performance benchmark script
 docs/
     brainstorming-session-results.md  # Design decisions and ideas
```

##  Demo Schema

### Customers Topic
```json
{
  "cus_id": "CUS000001",
  "name": "John Smith",
  "phone": "+1-555-123-4567",
  "event_time": "2025-10-19T12:00:00Z"
}
```

### Orders Topic
```json
{
  "ord_id": "ORD00000001",
  "cus_id": "CUS000001",
  "product_id": "PROD001",
  "quantity": 2,
  "amount": 299.99,
  "producer_ts_ms": 1729342800000,
  "event_time": "2025-10-19T12:00:00Z"
}
```

##  Troubleshooting

### Kafka not starting
```powershell
# Check logs
docker-compose logs kafka

# Restart with clean state
docker-compose down -v
docker-compose up -d
```

### RisingWave connection failed
```powershell
# Check if RisingWave is ready
docker-compose ps risingwave

# View logs
docker-compose logs risingwave

# Test connection
psql -h localhost -p 4566 -d dev -U root -c "SELECT 1"
```

### No data in materialized views
```powershell
# Check if sources are created
psql -h localhost -p 4566 -d dev -U root -c "SHOW SOURCES"

# Check if topics have data
docker exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 5
```

##  Grafana Dashboard (Optional)

If started with `--profile monitoring`:

1. Access Grafana: http://localhost:3000
2. Login: admin / admin
3. Add PostgreSQL datasource:
   - Host: risingwave:4566
   - Database: dev
   - User: root
   - SSL Mode: disable
4. Create panels querying materialized views

##  Next Steps

- [ ] Add time-windowed aggregations (hourly/daily stats)
- [ ] Implement cascading materialized views
- [ ] Compare with FlinkSQL implementation
- [ ] Add Prometheus metrics export
- [ ] Test with schema evolution scenarios

##  References

- [RisingWave Documentation](https://docs.risingwave.com/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Materialized View Best Practices](https://docs.risingwave.com/docs/current/sql-materialized-view/)

##  Contributing

This is a demo/prototype project for learning RisingWave capabilities.

##  License

MIT
