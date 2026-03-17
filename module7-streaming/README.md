# Setup

* uv init -p 3.12 (flink does not work with 3.13 probably)
* uv add kafka-python pandas pyarrow (pyarrow let python work with apache arrow data format, here for the parquet data)
* create docker-compose.yml
* docker compose up redpanda -d
* docker compose logs redpanda -f (forward)

# Producer and consumer to and from the stream
* create folder notebooks (here we will not use pyflink yet, only kafka plain python libraries)
* create producer.ipynb: uv add --dev jupyter (dev to not include the dependency in the package)
* test something (print(123)) then accept to install some extensions and use as python environment the local module7-streaming one
* source from url, now assume this is happening in real-time and we want to capture these events and send them somewhere e.g. in the datalake for further consuming and processing
*  TODAY: we are putting the data in the stream and later we are consuming from the stream
* i already had postgres running locally: sudo lsof -i :5432 thats why im changing port mapping to 5433 instead of 5432
* we put that into a table  uv add --dev pgcli or better: uvx pgcli (that way we run it without installing it)

```
uvx pgcli -h localhost -p 5433 -U postgres -d postgres
```

```
CREATE TABLE processed_events (
    PULocationID INTEGER,
    DOLocationID INTEGER,
    trip_distance DOUBLE PRECISION,
    total_amount DOUBLE PRECISION,
    pickup_datetime TIMESTAMP
);
```

# flink

flink is a streaming processing platform: 

* it can take care of always processing, reliably retring on failure, aggregating, processing date events etc, 
* typically we have flink cluster or set of flink maachines that are always listening to kafka stream and doing something with these events as they arrive
* now the consumer was a jupyter notebook, but when we deploy it to flink, that would be running in the flink cluster: we will set this up now and then flink will only take care of the consumption part; in reality the producer will be whatever 

chown $(whoami) src:

if i dont create src folder in advance, so that it will be owned by me, docker will create it but then it will only be accessible by root, and then i would have to change that manually

* flink on http://localhost:8081

* we will use flink also for aggregating: 

```
CREATE TABLE processed_events_aggregated (
    window_start TIMESTAMP,
    PULocationID INTEGER,
    num_trips BIGINT,
    total_revenue DOUBLE PRECISION,
    PRIMARY KEY (window_start, PULocationID)
);
```

* instead of sending data from the parquet file that we already have, we use a process that is generating data: pretending that its happening in realtime -> also we want to see how flink it is handling whn events are delayed 

* watermark means how much tolerance we have if the event arrived late. here: 5 seconds. for example: if event was LATE (6s) so probably we will not process it immediately, for LATE (3s) it is ok we will process it. 

Example: 

FLINK                                       DB               

window-s., window-e.,PU

(12:00:00, 12:00:05, 10, 5)              -> (12:00:00, 12:00:05, 10, 5)

now it is 12:00: 

flink keeps track what events we have
for this window and for this PU id

it waits for 5 seconds.
it sees within that window 5 events. 
and when the window is over,
then it saves to postgres 

then arrives an event that was generated 
at 12:00:03 -> but arrives 12:00:13       -> (12:00:00, 12:00:05, 10, 6) 

it goes and does an upsert in the db 
for the window and PU as key






