# Data 
https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet

# Setup 
* docker compose down -v to get rid of everything from the workshop
* docker compose build to build pyflink-workshop from Dockerfile
* docker compose up -d
* together it would have been docker compose up --build -d


This gives us:

Redpanda (Kafka-compatible broker) on localhost:9092
Flink Job Manager at http://localhost:8081
Flink Task Manager
PostgreSQL on localhost:5432 (user: postgres, password: postgres) -> 5433 in my case 

* create table in db:
```
CREATE TABLE tripdata (
    lpep_pickup_datetime VARCHAR,
    lpep_dropoff_datetime VARCHAR,
    PULocationID INTEGER,
    DOLocationID INTEGER,
    passenger_count INTEGER,
    trip_distance DOUBLE PRECISION,
    tip_amount DOUBLE PRECISION,
    total_amount DOUBLE PRECISION
);
```

# Question 1. Redpanda version
Run rpk version inside the Redpanda container:

docker exec -it module7-streaming-redpanda-1 rpk version

What version of Redpanda are you running?

### Answer: v25.3.9

# Question 2. Sending data to Redpanda
Create a topic called green-trips:

docker exec -it module7-streaming-redpanda-1  rpk topic create green-trips
Now write a producer to send the green taxi data to this topic.

Read the parquet file and keep only these columns:

lpep_pickup_datetime
lpep_dropoff_datetime
PULocationID
DOLocationID
passenger_count
trip_distance
tip_amount
total_amount
Convert each row to a dictionary and send it to the green-trips topic. You'll need to handle the datetime columns - convert them to strings before serializing to JSON

Measure the time it takes to send the entire dataset and flush:

from time import time

t0 = time()

# send all rows ...

producer.flush()

t1 = time()
print(f'took {(t1 - t0):.2f} seconds')
How long did it take to send the data?

10 seconds
60 seconds
120 seconds
300 seconds

### Answer: took 9.26 seconds

# Question 3. Consumer - trip distance
Write a Kafka consumer that reads all messages from the green-trips topic (set auto_offset_reset='earliest').

Count how many trips have a trip_distance greater than 5.0 kilometers.

How many trips have trip_distance > 5?

6506
7506
8506
9506

49416 rows in df and in table 'tripdata'. 

Query:

```
select count(*) 
from tripdata 
where trip_distance > 5
```

### Answer: 8506


# Part 2: PyFlink (Questions 4-6)

## How to drop and recreate the stream? 
 docker exec -it module7-streaming-redpanda-1 rpk topic delete green-trips
 docker exec -it module7-streaming-redpanda-1  rpk topic create green-trips


# Question 4. Tumbling window - pickup location

 * i created green_tripdata_job_tumbling_window_pul.py in ./src/jobs/
 * i created the target table in db: 
 ```
CREATE TABLE tripdata_events_aggregated (
    window_start TIMESTAMP(3),
    PULocationID INT,
    num_trips BIGINT,
    PRIMARY KEY (window_start, PULocationID)
);
```
* i recreated the stream: 
 docker exec -it module7-streaming-redpanda-1 rpk topic delete green-trips
 docker exec -it module7-streaming-redpanda-1  rpk topic create green-trips

* i submitted the job: docker exec -it module7-streaming-jobmanager-1 flink run -py /opt/src/job/green_tripdata_job_tumbling_window_pul.py

* i send the events (producer)

* I queried:

```
SELECT PULocationID, num_trips
FROM tripdata_events_aggregated
ORDER BY num_trips DESC
LIMIT 3;
```

postgres@localhost:postgres> SELECT PULocationID, num_trips
 FROM tripdata_events_aggregated
 ORDER BY num_trips DESC
 LIMIT 3;
+--------------+-----------+
| pulocationid | num_trips |
|--------------+-----------|
| 74           | 30        |
| 74           | 28        |
| 74           | 26        |
+--------------+-----------+
SELECT 3
Time: 0.007s

### Answer: 74

# Question 5. Session window - longest streak
Create another Flink job that uses a session window with a 5-minute gap on PULocationID, using lpep_pickup_datetime as the event time with a 5-second watermark tolerance.

A session window groups events that arrive within 5 minutes of each other. When there's a gap of more than 5 minutes, the window closes.

Write the results to a PostgreSQL table and find the PULocationID with the longest session (most trips in a single session).

How many trips were in the longest session?

12
31
51
81

* i created green_tripdata_job_session_window.py in ./src/jobs/
* i created the target table in db: 

```
CREATE TABLE tripdata_events_streaks (
    PULocationID INT,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    num_trips BIGINT,
    PRIMARY KEY (window_start, window_end, PULocationID)
);
```

* i recreated the stream: 
 docker exec -it module7-streaming-redpanda-1 rpk topic delete green-trips
 docker exec -it module7-streaming-redpanda-1  rpk topic create green-trips

* submit: docker exec -it module7-streaming-jobmanager-1 flink run -py /opt/src/job/green_tripdata_job_session_window.py

* i send the events (producer)

* Query: 

```
with hlp as (
    select 
        PULocationID,
        window_start,
        window_end,
        window_end - window_start as window_duration,
        num_trips
    from tripdata_events_streaks
)
SELECT *
FROM hlp
ORDER BY num_trips DESC
LIMIT 20
;
```

+--------------+---------------------+---------------------+-----------------+-----------+
| pulocationid | window_start        | window_end          | window_duration | num_trips |
|--------------+---------------------+---------------------+-----------------+-----------|
| 74           | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 236       |
| 75           | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 83        |
| 166          | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 36        |
| 43           | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 33        |
| 41           | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 28        |
| 74           | 2025-10-03 19:57:26 | 2025-10-03 22:04:20 | 2:06:54         | 27        |
| 65           | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 23        |
| 95           | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 21        |
| 75           | 2025-10-03 19:57:26 | 2025-10-03 22:04:20 | 2:06:54         | 21        |
| 130          | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 21        |
| 74           | 2025-10-05 19:16:30 | 2025-10-05 20:06:32 | 0:50:02         | 18        |
| 82           | 2025-10-01 06:51:02 | 2025-10-01 14:13:07 | 7:22:05         | 15        |
:


### Answer: 236
This is not in the range of any of the answer options, so i have to go with the highest one given: 
81


# Question 6. Tumbling window - largest tip
Create a Flink job that uses a 1-hour tumbling window to compute the total tip_amount per hour (across all locations).

Which hour had the highest total tip amount?

2025-10-01 18:00:00
2025-10-16 18:00:00
2025-10-22 08:00:00
2025-10-30 16:00:00

* i created green_tripdata_job_tumbling_window_tip_amount.py in ./src/jobs/
* i created the target table in db: 

```
CREATE TABLE tripdata_events_tip_amount_hourly (
    window_start TIMESTAMP(3),
    tip_amount DOUBLE PRECISION,
    PRIMARY KEY (window_start)
);
```

* i recreated the stream: 
 docker exec -it module7-streaming-redpanda-1 rpk topic delete green-trips
 docker exec -it module7-streaming-redpanda-1  rpk topic create green-trips

* submit: docker exec -it module7-streaming-jobmanager-1 flink run -py /opt/src/job/green_tripdata_job_tumbling_window_tip_amount.py

* i send the events (producer)

* Query: 

```
select * 
from tripdata_events_tip_amount_hourly
order by tip_amount desc
limit 3
;
```

### Answer: 2025-10-16 18:00:00