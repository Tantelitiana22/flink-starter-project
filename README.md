creata topic from docker:
Run the next command: 

```
docker compose exec -it cli-tools bash
```
Then create the topic:

```
kafka-topics --bootstrap-server broker0:29092 --create --topic events --partitions 2 --replication-factor 2
```

description topic:
```
kafka-topics --bootstrap-server broker0:29092 --describe --topic events
```

The Flink Job Manager is available at http://localhost:9081
Launch the Flink SQL CLI by executing:

```
 docker exec -it flink-sql-client sql-client.sh
```
## SQL code for event stream:

```
CREATE TABLE events (
  eventId STRING,
  eventType STRING,
  event_ts BIGINT,
  payload MAP<STRING, STRING>,

  -- Convert epoch millis (BIGINT) to TIMESTAMP_LTZ
  ts AS TO_TIMESTAMP_LTZ(event_ts, 3),

  -- Define watermark on the converted timestamp
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'events',
  'properties.bootstrap.servers' = 'broker0:29092,broker1:29092,broker2:29092',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);


```
Query tester:
```
SELECT eventType, COUNT(*) as event_count FROM events GROUP BY eventType;
```
