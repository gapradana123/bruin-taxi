/* @bruin
name: staging.query
type: duckdb.sql

depends:
  - ingestion.trips
@bruin */

select taxi_type, COUNT(*) as jumlah 
from ingestion.trips 
GROUP BY taxi_type