# Run the Project in VS Code

## 1. Start Docker Desktop

Open Docker Desktop and wait until it says the engine is running.

If Docker shows an internal server error, restart Docker Desktop before running the commands below.

## 2. Open the Project

Open VS Code, then choose:

```text
File > Open Folder
```

Select:

```text
C:\Users\jinna\OneDrive\Documents\New project
```

Open a terminal:

```text
Terminal > New Terminal
```

## 3. Start the Full Pipeline

```powershell
docker compose up -d postgres kafka namenode datanode spark-master spark-worker
```

```powershell
docker compose exec postgres psql -U ecommerce -d ecommerce_analytics -f /sql/create_analytics_tables.sql
```

```powershell
docker compose exec namenode hdfs dfs -mkdir -p /data
```

```powershell
docker compose exec namenode hdfs dfs -chmod -R 777 /data
```

```powershell
docker compose up -d producer spark-streaming dashboard
```

Optional: run data quality checks manually:

```powershell
docker compose exec postgres psql -U ecommerce -d ecommerce_analytics -f /sql/data_quality_checks.sql
```

## 4. Open the Browser UIs

Main dashboard:

```text
http://localhost:8501
```

Spark UI:

```text
http://localhost:8081
```

Hadoop NameNode UI:

```text
http://localhost:9870
```

Optional Airflow UI:

```powershell
docker compose --profile airflow up -d airflow
```

```text
http://localhost:8085
```

## 5. Check the Pipeline

```powershell
docker compose ps
```

```powershell
docker compose logs --tail 50 producer
```

```powershell
docker compose exec postgres psql -U ecommerce -d ecommerce_analytics -f /sql/analyst_queries.sql
```

## 6. Stop the Project

```powershell
docker compose down
```
