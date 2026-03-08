import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

RAW_BASE = spark.conf.get("raw_base_path", "dbfs:/tmp/nyc_taxi/raw")

TRIPS_PATH = f"{RAW_BASE}/yellow/trips"
ZONES_PATH = f"{RAW_BASE}/reference/taxi_zone_lookup.csv"

@dlt.table(
    name="bronze_yellow_trips",
    comment="Raw Yellow taxi trips ingested from TLC parquet files (bronze)."
)
def bronze_yellow_trips():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(TRIPS_PATH)
        .withColumn("_ingest_ts", F.current_timestamp())
    )

@dlt.table(
    name="bronze_taxi_zones",
    comment="Taxi zone lookup table (reference)."
)
def bronze_taxi_zones():
    return (
        spark.read.format("csv")
        .option("header", True)
        .load(ZONES_PATH)
        .withColumnRenamed("LocationID", "location_id")
        .withColumnRenamed("Borough", "borough")
        .withColumnRenamed("Zone", "zone")
        .withColumnRenamed("service_zone", "service_zone")
    )

@dlt.table(
    name="silver_yellow_trips",
    comment="Cleaned yellow taxi trips (silver)."
)
@dlt.expect_or_drop("pickup_not_null", "tpep_pickup_datetime IS NOT NULL")
@dlt.expect_or_drop("dropoff_not_null", "tpep_dropoff_datetime IS NOT NULL")
@dlt.expect_or_drop("positive_distance", "trip_distance >= 0 AND trip_distance <= 200")
@dlt.expect_or_drop("positive_total_amount", "total_amount >= -50 AND total_amount <= 10000")
def silver_yellow_trips():
    df = dlt.read_stream("bronze_yellow_trips")

    df = (
        df.withColumn("pickup_ts", F.to_timestamp("tpep_pickup_datetime"))
          .withColumn("dropoff_ts", F.to_timestamp("tpep_dropoff_datetime"))
          .withColumn("pickup_date", F.to_date("pickup_ts"))
          .withColumn("dropoff_date", F.to_date("dropoff_ts"))
    )

    df = df.withColumn(
        "trip_key",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("VendorID").cast("string"), F.lit("")),
                F.coalesce(F.col("pickup_ts").cast("string"), F.lit("")),
                F.coalesce(F.col("dropoff_ts").cast("string"), F.lit("")),
                F.coalesce(F.col("PULocationID").cast("string"), F.lit("")),
                F.coalesce(F.col("DOLocationID").cast("string"), F.lit("")),
                F.coalesce(F.col("passenger_count").cast("string"), F.lit("")),
                F.coalesce(F.col("trip_distance").cast("string"), F.lit("")),
                F.coalesce(F.col("total_amount").cast("string"), F.lit("")),
            ),
            256,
        ),
    )

    w = Window.partitionBy("trip_key").orderBy(F.col("_ingest_ts").desc())
    df = df.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")

    df = df.drop("tpep_pickup_datetime", "tpep_dropoff_datetime")
    return df

@dlt.table(
    name="gold_fact_yellow_trips",
    comment="Yellow taxi trips enriched with pickup/dropoff zone names (gold fact)."
)
def gold_fact_yellow_trips():
    trips = dlt.read("silver_yellow_trips")
    zones = dlt.read("bronze_taxi_zones")

    pu = zones.select(
        F.col("location_id").cast("int").alias("pu_location_id"),
        F.col("borough").alias("pu_borough"),
        F.col("zone").alias("pu_zone"),
        F.col("service_zone").alias("pu_service_zone"),
    )
    do = zones.select(
        F.col("location_id").cast("int").alias("do_location_id"),
        F.col("borough").alias("do_borough"),
        F.col("zone").alias("do_zone"),
        F.col("service_zone").alias("do_service_zone"),
    )

    enriched = (
        trips
        .withColumn("PULocationID", F.col("PULocationID").cast("int"))
        .withColumn("DOLocationID", F.col("DOLocationID").cast("int"))
        .join(pu, F.col("PULocationID") == F.col("pu_location_id"), "left")
        .join(do, F.col("DOLocationID") == F.col("do_location_id"), "left")
        .drop("pu_location_id", "do_location_id")
    )
    return enriched

@dlt.table(
    name="gold_kpi_daily_borough",
    comment="Daily KPI: trips + revenue by pickup borough (gold mart)."
)
def gold_kpi_daily_borough():
    f = dlt.read("gold_fact_yellow_trips")
    return (
        f.groupBy("pickup_date", "pu_borough")
         .agg(
             F.count("*").alias("trips_cnt"),
             F.sum("total_amount").alias("total_revenue"),
             F.avg("trip_distance").alias("avg_distance"),
             F.expr("percentile_approx(total_amount, 0.95)").alias("p95_total_amount"),
         )
    )

@dlt.table(
    name="gold_top_routes_daily",
    comment="Top routes per day by trip count (pickup zone -> dropoff zone)."
)
def gold_top_routes_daily():
    f = dlt.read("gold_fact_yellow_trips")
    routes = (
        f.groupBy("pickup_date", "pu_zone", "do_zone")
         .agg(
             F.count("*").alias("trips_cnt"),
             F.avg("trip_distance").alias("avg_distance"),
             F.avg("total_amount").alias("avg_total_amount"),
         )
    )
    w = Window.partitionBy("pickup_date").orderBy(F.col("trips_cnt").desc())
    return routes.withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= 50)
