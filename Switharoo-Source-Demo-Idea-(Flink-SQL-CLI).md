

## Prepare

Store at most 10mb data in kafka with log retention enabled.

```
cleanup.policy=delete
log.retention.check.interval.ms=10000 (10s, default is 5min)
log.retention.bytes=10485760 (10mb)
```

https://www.allprogrammingtutorials.com/tutorials/configuring-messages-retention-time-in-kafka.php

## Sync/Backup data from Kafka to HDFS periodically

We use the Kafka message timestamp to calculate the partition file name, a partition represents Kafka's data in that range of time. 
Thus, we will use the partition file name to derive the handover offset, can also be other criteria in the future. 

```sql
CREATE TABLE kafka (
    user_id BIGINT,
    item_id BIGINT,
    category_id BIGINT,
    behavior STRING,
    rowtime TIMESTAMP(3), 
    -- the above field are from Kafka value in JSON format
    kafka_ts TIMESTAMP(3)  -- this field is from Kafka message timestamp
) WITH (
    'connector' = 'kafka',
    'topic' = 'user_behavior',
    'properties.zookeeper.connect' = 'localhost:2181', 
    'properties.bootstrap.servers' = 'localhost:9092', 
    'scan.startup.mode' = 'earliest-offset',  
    -- 'scan.startup.timestamp' = '2020-06-29 10:00:00',
    -- 'scan.end.timestamp' = '2020-06-29 11:00:00',
    'format' = 'json',
    'timestamp.field' = 'kafka_ts'
);

CREATE TABLE hdfs (
    user_id BIGINT,
    item_id BIGINT,
    category_id BIGINT,
    behavior STRING,
    dt STRING
) PARTITIONED BY (dt) 
WITH (
    'connector' = 'filesystem',
    'path' = 'hdfs://namenode:port/user_behavior',
    'format' = 'parquet',
    'sink.partition-commit.delay' = '1 h',
    'sink.partition-commit.policy.kind' = 'success-file'
);

-- start a long running streaming job to synchronizing data from Kafka to HDFS partitions
-- you can also periodically submit batch jobs every day to synchronize per-day data
INSERT INTO hdfs 
SELECT user_id, item_id, category_id, behavior, rowtime, DATE_FORMAT(kafka_ts, 'yyyy-MM-dd-HH')
FROM kafka;
-- you can of course do some other filtering/deduplication 
-- when synchronizing the data according to your business
```

## Run Hybrid source to read data from HDFS + Kafka

```sql
CREATE TABLE hybrid (
    user_id BIGINT,
    item_id BIGINT,
    category_id BIGINT,
    behavior STRING,
    rowtime TIMESTAMP(3),
    WATERMARK FOR rowtime AS rowtime - INTERVAL '5' SECOND
) WITH (
    'connector' = 'hybrid',
    'historical.connector' = 'filesystem',
    'historical.filesystem.path' = 'hdfs://namenode:port/user_behavior',
    'historical.filesystem.format' = 'parquet',
    'incremental.connector' = 'kafka',
    'incremental.kafka.topic' = 'user_behavior',
    'incremental.kafka.properties.zookeeper.connect' = 'localhost:2181', 
    'incremental.kafka.properties.bootstrap.servers' = 'localhost:9092', 
    'incremental.kafka.format' = 'json'
);

SET execution.type = streaming;

-- should equal to row counts in Kafka without log retention
SELECT COUNT(*) FROM hybrid; 

-- apply window on the event time
SELECT TUMBLE_START(rowtime, INTERVAL '1' HOUR), COUNT(*)
FROM hybrid
WHERE behavior = 'buy'
GROUP BY TUMBLE(rowtime, INTERVAL '1' HOUR);
```
