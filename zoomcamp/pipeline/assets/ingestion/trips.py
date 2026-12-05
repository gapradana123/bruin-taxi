"""@bruin
name: ingestion.trips
type: python
image: python:3.11
connection: duckdb-default

materialization:
  type: table
  strategy: delete+insert
  incremental_key: source_filename

columns:
  - name: pickup_datetime
    type: timestamp
    description: "When the meter was engaged"
  - name: dropoff_datetime
    type: timestamp
    description: "When the meter was disengaged"
@bruin"""

import os
import json
import pandas as pd
from pathlib import Path
import requests

def materialize():
    start_date = pd.Timestamp(os.environ["BRUIN_START_DATE"])
    end_date = pd.Timestamp(os.environ["BRUIN_END_DATE"])
    taxi_types = json.loads(os.environ["BRUIN_VARS"]).get("taxi_types", ["yellow"])
    print(type(start_date))
    print(end_date)
    print(taxi_types)
    base_url = 'https://d37ci6vzurychx.cloudfront.net/trip-data'
    # Define destination directory
    data_dir = Path("data")
    # Create directory if it doesn't exist
    data_dir.mkdir(parents=True, exist_ok=True)
    # Rename columns dict
    cols_dict = {
        "tpep_pickup_datetime": "pickup_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "PULocationID": "pickup_location_id",
        "DOLocationID": "dropoff_location_id"
    }

    # Generate list of months between start and end dates
    months = pd.date_range(
        start=start_date.replace(day=1),
        end=(end_date - pd.Timedelta(days=1)).replace(day=1),
        freq="MS"
    )

    # Fetch parquet files from:
    # https://d37ci6vzurychx.cloudfront.net/trip-data/{taxi_type}_tripdata_{year}-{month}.parquet
    arr_df =[]
    for taxi_type in taxi_types:
      for month in months:
        filename = f'{taxi_type}_tripdata_{month.year}-{month.month:02d}.parquet'
        down_url = f'{base_url}/{filename}'
        file_path = data_dir / filename
        # If file_path already exists skip the download
        if file_path.exists():
          print(f"Skipping {filename} (already exists)")
        else:  
          # Download data from 'down_url' and save to 'file_path'
          download_data(down_url, file_path)
        # Load parquet file into Pandas DataFrame
        df = pd.read_parquet(file_path, engine="pyarrow")
        # Add metadata columns
        df["source_filename"] = filename
        df["taxi_type"] = taxi_type
        arr_df.append(df)

    # combine all dataframe
    final_dataframe = df = pd.concat(arr_df, ignore_index=True)

    # Rename columns
    final_dataframe = final_dataframe.rename(columns=cols_dict)

    return final_dataframe


def download_data(down_url, file_path):
  # Download Parquet file in chunks
  response = requests.get(down_url, stream=True)
  response.raise_for_status()

  with open(file_path, "wb") as f:
      for chunk in response.iter_content(chunk_size=8192):
          if chunk:
              f.write(chunk)

  print(f"Downloaded to: {file_path}")