# Question 4. session window - longest streak

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

topic_name = "green-trips"

def create_events_source_kafka(t_env):
    table_name = "tripdata_events"
    source_ddl = f"""
        CREATE TABLE {table_name} (
            lpep_pickup_datetime VARCHAR,
            lpep_dropoff_datetime VARCHAR,
            PULocationID INTEGER,
            DOLocationID INTEGER,
            passenger_count INTEGER,
            trip_distance DOUBLE PRECISION,
            tip_amount DOUBLE PRECISION,
            total_amount DOUBLE PRECISION,
            event_timestamp AS TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss'),
            WATERMARK for event_timestamp as event_timestamp - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = 'redpanda:29092',
            'topic' = '{topic_name}',
            'scan.startup.mode' = 'earliest-offset',
            'properties.auto.offset.reset' = 'earliest',
            'format' = 'json'
        );
        """
    t_env.execute_sql(source_ddl)
    return table_name

"""
Create another Flink job that uses a session window with a 5-minute gap on PULocationID, using lpep_pickup_datetime as the event time with a 5-second watermark tolerance.

A session window groups events that arrive within 5 minutes of each other. When there's a gap of more than 5 minutes, the window closes.

Write the results to a PostgreSQL table and find the PULocationID with the longest session (most trips in a single session).
"""

def create_events_aggregated_sink(t_env):
    table_name = 'tripdata_events_streaks'
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            PULocationID INT,
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            num_trips BIGINT,
            PRIMARY KEY (PULocationID, window_start, window_end) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://postgres:5432/postgres',
            'table-name' = '{table_name}',
            'username' = 'postgres',
            'password' = 'postgres',
            'driver' = 'org.postgresql.Driver'
        );
        """
    t_env.execute_sql(sink_ddl)
    return table_name


def log_aggregation():
    env = StreamExecutionEnvironment.get_execution_environment()
    # TEMP FIX
    # disable checkpointing
    env.enable_checkpointing(10 * 1000)

    # env.set_parallelism(3)
    env.set_parallelism(1)  # The green-trips topic has 1 partition

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    
    # try:
    #     source_table = create_events_source_kafka(t_env)
    #     aggregated_table = create_events_aggregated_sink(t_env)

    #     t_env.execute_sql(f"""
    #     INSERT INTO {aggregated_table}
    #     SELECT
    #         PULocationID,
    #         window_start,
    #         window_end,
    #         COUNT(*) AS num_trips
    #     FROM TABLE(
    #         SESSION(TABLE {source_table}, DESCRIPTOR(event_timestamp), INTERVAL '5' MINUTES)
    #     )
    #     GROUP BY PULocationID, window_start, window_end;

    #     """).wait()  # SESSION(...) returns a virtual table with extra columns: original columns + window_start + window_end

    # except Exception as e:
    #     print("Writing records from Kafka to JDBC failed:", str(e))
    try:
        source_table = create_events_source_kafka(t_env)
        aggregated_table = create_events_aggregated_sink(t_env)

        t_env.execute_sql(f"""
        INSERT INTO {aggregated_table}
        SELECT
            PULocationID,
            window_start,
            window_end,
            COUNT(*) AS num_trips
        FROM TABLE(
            SESSION(
                TABLE {source_table},
                DESCRIPTOR(event_timestamp),
                INTERVAL '5' MINUTES
            )
        )
        GROUP BY
            PULocationID,
            window_start,
            window_end;

        """).wait()  # SESSION(...) returns a virtual table with extra columns: original columns + window_start + window_end

    except Exception as e:
        print("Writing records from Kafka to JDBC failed:", str(e))


if __name__ == '__main__':
    log_aggregation()