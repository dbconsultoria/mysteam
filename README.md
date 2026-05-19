# mystream — Real-Time Data Pipeline with Kafka + Debezium + Spark

**Author:** Rodrigo Ribeiro — [linkedin.com/in/rodrigo-ribeiro-pro](https://www.linkedin.com/in/rodrigo-ribeiro-pro/)

A streaming pipeline that captures MySQL changes in real time using CDC (Change Data Capture), processes them with Spark Structured Streaming, and persists data in a Medallion architecture (Bronze → Silver → Gold).

---

## Architecture

```
MySQL (mydb)
    │
    ▼  CDC (Change Data Capture)
Debezium Connect
    │
    ▼
Apache Kafka ──────────────── Kafka UI (port 8090)
    │
    ▼  Spark Structured Streaming
Bronze (raw JSON + Kafka metadata)
    │
    ▼  parse, typing, soft-delete filter
Silver (clean, typed data)
    │
    ▼  aggregation via foreachBatch
Gold (orders_summary by customer/date)
```

---

## Stack

| Component         | Technology                  | Version |
|-------------------|-----------------------------|---------|
| CDC               | Debezium                    | 2.6     |
| Message Broker    | Apache Kafka (Confluent)    | 7.6.1   |
| Stream Processing | Spark Structured Streaming  | 3.5     |
| Monitoring        | Kafka UI                    | latest  |
| Orchestration     | Docker Compose              | —       |

---

## Source Database Schema (mydb)

| Table           | Description                          | PK              |
|-----------------|--------------------------------------|-----------------|
| tbcategories    | Product categories                   | code            |
| tbcustomers     | Customer data                        | code            |
| tbproducts      | Products with category FK            | code            |
| tborders        | Orders with customer FK              | code            |
| tborderdetail   | Order line items (no PK — composite) | orders, product |

> **Note:** `tborderdetail` has no primary key. The Debezium connector uses `orders + product` as a composite message key via `message.key.columns`.

---

## Kafka Topics Created

| Topic                        | Description                        |
|------------------------------|------------------------------------|
| mystream.mydb.tbcategories   | CDC events for categories          |
| mystream.mydb.tbcustomers    | CDC events for customers           |
| mystream.mydb.tbproducts     | CDC events for products            |
| mystream.mydb.tborders       | CDC events for orders              |
| mystream.mydb.tborderdetail  | CDC events for order line items    |
| schema-changes.mydb          | Debezium internal schema history   |
| debezium_configs             | Debezium connector configs         |
| debezium_offsets             | Debezium offset tracking           |
| debezium_status              | Debezium status tracking           |

---

## Project Structure

```
mystream/
├── docker-compose.yml              # Kafka, Zookeeper, Debezium, Kafka UI
├── debezium/
│   └── register-connector.json     # Debezium CDC connector config
├── spark/
│   └── jobs/
│       ├── bronze_orders_streaming.py
│       ├── silver_orders_streaming.py
│       └── gold_orders_streaming.py
├── scripts/
│   └── check_mysql_binlog.py       # Pre-flight MySQL binlog check
└── README.md
```

---

## Prerequisites

### 1. MySQL binlog must be enabled

The MySQL image (`dbconsultoria/mysql-mydb:1.0`) already ships with binlog enabled in ROW mode. Verify before starting:

```powershell
pip install mysql-connector-python
python scripts/check_mysql_binlog.py
```

Expected output:
```
✅ Binlog enabled: ON
✅ Format ROW: ROW
✅ Row image FULL: FULL
✅ MySQL is ready for CDC!
```

### 2. MySQL user must have CDC privileges

The `myusr` account needs `RELOAD`, `REPLICATION SLAVE`, and `REPLICATION CLIENT` privileges. Grant them with:

```powershell
docker exec -it mysql_mydb mysql -u root -pmypswd -e "GRANT RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'myusr'@'%'; FLUSH PRIVILEGES;"
```

> **Important:** This step is required before registering the connector. Without `RELOAD`, Debezium fails during the initial snapshot with:
> `Access denied; you need (at least one of) the RELOAD or FLUSH_TABLES privilege(s)`

---

## How to Run

### Step 1 — Ensure MySQL is running

The MySQL database runs in a separate Docker Compose. Start it from its own directory before proceeding.

### Step 2 — Start the streaming infrastructure

```powershell
cd D:\Github\mysteam
docker compose up -d
```

Wait ~30 seconds for Debezium to fully initialize.

### Step 3 — Register the Debezium connector

```powershell
Invoke-RestMethod -Method POST -Uri http://localhost:8083/connectors `
  -ContentType "application/json" `
  -Body (Get-Content debezium\register-connector.json -Raw)
```

Expected response: a JSON object showing the connector name and config.

### Step 4 — Verify topics in Kafka UI

Open **http://localhost:8090** and confirm the following topics exist with messages:

- `mystream.mydb.tborders`
- `mystream.mydb.tborderdetail`
- `mystream.mydb.tbcustomers`
- `mystream.mydb.tbproducts`
- `mystream.mydb.tbcategories`

### Step 5 — Run Spark Streaming jobs

```powershell
# Bronze layer
spark-submit spark/jobs/bronze_orders_streaming.py

# Silver layer (after Bronze is running)
spark-submit spark/jobs/silver_orders_streaming.py

# Gold layer (after Silver is running)
spark-submit spark/jobs/gold_orders_streaming.py
```

---

## Troubleshooting

### Issue 1 — Kafka topics not appearing after connector registration

**Symptom:** Only internal Debezium topics show in Kafka UI (`debezium_configs`, `debezium_offsets`, `debezium_status`). No table topics.

**Diagnosis:** Check Debezium logs:

```powershell
docker logs debezium --tail 50
```

---

### Issue 2 — `RELOAD` privilege error

**Error in logs:**
```
Access denied; you need (at least one of) the RELOAD or FLUSH_TABLES privilege(s) for this operation
```

**Cause:** The MySQL user lacks the `RELOAD` privilege required by Debezium for the initial snapshot (it issues `FLUSH TABLES WITH READ LOCK` internally).

**Fix:** Grant the required privileges and restart the connector:

```powershell
# Grant privileges
docker exec -it mysql_mydb mysql -u root -pmypswd -e "GRANT RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'myusr'@'%'; FLUSH PRIVILEGES;"

# Restart the connector
Invoke-RestMethod -Method POST -Uri http://localhost:8083/connectors/mydb-connector/restart `
  -ContentType "application/json"
```

---

### Issue 3 — `tborderdetail` has no primary key

**Cause:** `tborderdetail` uses only foreign keys (`orders`, `product`) with no dedicated PK. Debezium requires a key to track row-level changes.

**Fix:** The connector config uses `message.key.columns` to define a composite key:

```json
"message.key.columns": "mydb.tborderdetail:orders,product"
```

This is already included in `debezium/register-connector.json`.

---

### Issue 4 — PowerShell `curl` syntax not working

**Error:**
```
Cannot bind parameter 'Headers'. Cannot convert the "Content-Type: application/json" value...
```

**Cause:** PowerShell's `curl` is an alias for `Invoke-WebRequest`, which has different syntax than Unix `curl`.

**Fix:** Use `Invoke-RestMethod` instead:

```powershell
# Register connector
Invoke-RestMethod -Method POST -Uri http://localhost:8083/connectors `
  -ContentType "application/json" `
  -Body (Get-Content debezium\register-connector.json -Raw)

# Restart connector
Invoke-RestMethod -Method POST `
  -Uri http://localhost:8083/connectors/mydb-connector/restart `
  -ContentType "application/json"

# Check connector status
Invoke-RestMethod -Uri http://localhost:8083/connectors/mydb-connector/status
```

---

### Issue 5 — `Get-Content` file not found

**Error:**
```
Get-Content: Cannot find path 'C:\Users\Win11\debezium\register-connector.json'
```

**Cause:** Command was run from the wrong directory.

**Fix:** Navigate to the project root first:

```powershell
cd D:\Github\mysteam
```

---

## Useful Commands

```powershell
# Check connector status
Invoke-RestMethod -Uri http://localhost:8083/connectors/mydb-connector/status

# List all connectors
Invoke-RestMethod -Uri http://localhost:8083/connectors

# Delete and re-register connector (full reset)
Invoke-RestMethod -Method DELETE -Uri http://localhost:8083/connectors/mydb-connector
Invoke-RestMethod -Method POST -Uri http://localhost:8083/connectors `
  -ContentType "application/json" `
  -Body (Get-Content debezium\register-connector.json -Raw)

# View Debezium logs
docker logs debezium --tail 100

# Stop all containers
docker compose down

# Stop and remove volumes (full reset)
docker compose down -v
```

---

## Network

All containers share the external Docker network `lakehouse_net`, which is also used by the MySQL, Spark, Airflow, and Kyuubi services from the [myspark](https://github.com/dbconsultoria/myspark) project.

```powershell
# Inspect network and confirm all containers are connected
docker network inspect lakehouse_net
```
