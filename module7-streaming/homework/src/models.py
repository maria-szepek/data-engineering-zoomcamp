# typically everything related to dataclasses and used by both producer and consumer

"""df:
 #   Column                 Non-Null Count  Dtype         
---  ------                 --------------  -----         
 0   lpep_pickup_datetime   49416 non-null  datetime64[us]
 1   lpep_dropoff_datetime  49416 non-null  datetime64[us]
 2   PULocationID           49416 non-null  int32         
 3   DOLocationID           49416 non-null  int32         
 4   passenger_count        44401 non-null  float64       
 5   trip_distance          49416 non-null  float64       
 6   tip_amount             49416 non-null  float64       
 7   total_amount           49416 non-null  float64  
"""

import pandas as pd
import json
import dataclasses
from dataclasses import dataclass


@dataclass
class Ride:
    lpep_pickup_datetime: str  # str instead of epoch milliseconds
    lpep_dropoff_datetime: str  # str instead of epoch milliseconds
    PULocationID: int
    DOLocationID: int
    passenger_count: int
    trip_distance: float
    tip_amount: float
    total_amount: float


def ride_from_row(row):
    return Ride(
        # lpep_pickup_datetime=int(row.lpep_pickup_datetime.timestamp() * 1000),
        # lpep_dropoff_datetime=int(row.lpep_dropoff_datetime.timestamp() * 1000),
        lpep_pickup_datetime=row.lpep_pickup_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        lpep_dropoff_datetime=row.lpep_dropoff_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        PULocationID=int(row.PULocationID),
        DOLocationID=int(row.DOLocationID),
        # passenger_count=int(row.passenger_count),
        passenger_count=int(row.passenger_count) if not pd.isna(row.passenger_count) else 0,
        trip_distance=float(row.trip_distance),
        tip_amount=float(row.tip_amount),
        total_amount=float(row.total_amount)
    )


def ride_serializer(ride):
    ride_dict = dataclasses.asdict(ride)
    ride_json = json.dumps(ride_dict).encode('utf-8')
    return ride_json


def ride_deserializer(data):
    json_str = data.decode('utf-8')
    ride_dict = json.loads(json_str)  # turns json str to python dict
    return Ride(**ride_dict)  # upacks values -> e.g. Ride(ride_id=1, distance=3.5)

