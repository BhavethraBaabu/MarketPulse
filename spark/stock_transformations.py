from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lag,
    avg,
    stddev_samp,
    when,
    round as spark_round,
)
from pyspark.sql.window import Window


ROOT = Path(__file__).resolve().parent.parent

INPUT_PATH = ROOT / "data" / "raw" / "stock_prices.csv"
OUTPUT_PATH = ROOT / "data" / "processed" / "spark_stock_metrics"


def main():

    spark = (
        SparkSession.builder
        .appName("MarketPulse-Stock-Analytics")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("Loading stock market data...")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(INPUT_PATH))
        )

        df = (
            df
            .withColumn("date", col("date").cast("date"))
            .withColumn("close", col("close").cast("double"))
            .withColumn("volume", col("volume").cast("long"))
        )

        window = (
            Window.partitionBy("ticker")
            .orderBy("date")
        )

        # Previous closing price
        df = df.withColumn(
            "previous_close",
            lag("close").over(window)
        )

        # Daily stock return
        df = df.withColumn(
            "daily_return_pct",
            spark_round(
                (
                    (col("close") - col("previous_close"))
                    / col("previous_close")
                ) * 100,
                6
            )
        )

        # Seven and thirty trading-day moving averages
        window_7 = window.rowsBetween(-6, 0)
        window_30 = window.rowsBetween(-29, 0)

        df = df.withColumn(
            "moving_avg_7",
            spark_round(avg("close").over(window_7), 6)
        )

        df = df.withColumn(
            "moving_avg_30",
            spark_round(avg("close").over(window_30), 6)
        )

        # Thirty-observation rolling volatility
        df = df.withColumn(
            "volatility_30d_pct",
            spark_round(
                stddev_samp("daily_return_pct").over(window_30),
                6
            )
        )

        # Previous 30 trading days' volume baseline
        previous_30 = window.rowsBetween(-30, -1)

        df = df.withColumn(
            "avg_volume_prev_30d",
            avg("volume").over(previous_30)
        )

        df = df.withColumn(
            "volume_stddev_prev_30d",
            stddev_samp("volume").over(previous_30)
        )

        # Volume anomaly score
        df = df.withColumn(
            "volume_zscore",
            (
                (col("volume") - col("avg_volume_prev_30d"))
                / col("volume_stddev_prev_30d")
            )
        )

        df = df.withColumn(
            "volume_anomaly",
            when(col("volume_zscore") >= 3, True)
            .otherwise(False)
        )

        print("\n========== SPARK ANALYTICS ==========")

        df.select(
            "ticker",
            "date",
            "close",
            "daily_return_pct",
            "moving_avg_7",
            "moving_avg_30",
            "volatility_30d_pct",
            "volume_anomaly"
        ).show(10, truncate=False)

        print("\nStock record counts:")

        df.groupBy("ticker").count().show()

        print("\nWriting transformed data to Parquet...")

        (
            df.write
            .mode("overwrite")
            .parquet(str(OUTPUT_PATH))
        )

        print(f"Output saved to: {OUTPUT_PATH}")
        print("Spark transformations completed.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
