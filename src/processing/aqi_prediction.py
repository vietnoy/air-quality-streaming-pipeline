from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lag, unix_timestamp, hour, dayofweek
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml import Pipeline
from clickhouse_driver import Client

from src.common import logger, settings


def get_spark_session() -> SparkSession:
    spark = SparkSession.builder \
        .appName("AQI Prediction MLlib") \
        .master("local[*]") \
        .config("spark.jars.packages", "com.github.housepower:clickhouse-native-jdbc-shaded:2.6.5") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_training_data(spark: SparkSession, city: str) -> DataFrame:
    clickhouse_client = Client(
        host=settings.clickhouse_host,
        port=9000,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
        database=settings.clickhouse_db
    )

    query = f"""
    SELECT
        city,
        measurement_hour,
        avg_aqi,
        avg_pm25,
        avg_pm10,
        avg_o3,
        avg_no2,
        avg_temperature,
        avg_humidity
    FROM hourly_aggregates
    WHERE city = '{city}'
    ORDER BY measurement_hour
    LIMIT 1000
    """

    result = clickhouse_client.execute(query)
    clickhouse_client.disconnect()

    columns = ["city", "measurement_hour", "avg_aqi", "avg_pm25", "avg_pm10", "avg_o3", "avg_no2", "avg_temperature", "avg_humidity"]
    df = spark.createDataFrame(result, columns)

    return df


def prepare_features(df: DataFrame) -> DataFrame:
    window_spec = Window.partitionBy("city").orderBy("measurement_hour")

    df_features = df.withColumn("aqi_lag_1h", lag("avg_aqi", 1).over(window_spec)) \
        .withColumn("aqi_lag_3h", lag("avg_aqi", 3).over(window_spec)) \
        .withColumn("aqi_lag_6h", lag("avg_aqi", 6).over(window_spec)) \
        .withColumn("pm25_lag_1h", lag("avg_pm25", 1).over(window_spec)) \
        .withColumn("hour_of_day", hour("measurement_hour")) \
        .withColumn("day_of_week", dayofweek("measurement_hour")) \
        .na.drop()

    return df_features


def train_model(df: DataFrame) -> Pipeline:
    feature_columns = [
        "aqi_lag_1h", "aqi_lag_3h", "aqi_lag_6h",
        "pm25_lag_1h", "avg_pm25", "avg_pm10",
        "avg_o3", "avg_no2", "avg_temperature",
        "avg_humidity", "hour_of_day", "day_of_week"
    ]

    assembler = VectorAssembler(inputCols=feature_columns, outputCol="features")

    lr = LinearRegression(
        featuresCol="features",
        labelCol="avg_aqi",
        predictionCol="predicted_aqi",
        maxIter=10,
        regParam=0.1,
        elasticNetParam=0.0
    )

    pipeline = Pipeline(stages=[assembler, lr])

    model = pipeline.fit(df)

    logger.info("Model training completed")

    return model


def evaluate_model(model: Pipeline, df: DataFrame):
    predictions = model.transform(df)

    predictions.select("avg_aqi", "predicted_aqi").show(20)

    lr_model = model.stages[-1]
    logger.info(f"RMSE: {lr_model.summary.rootMeanSquaredError}")
    logger.info(f"R2: {lr_model.summary.r2}")
    logger.info(f"Coefficients: {lr_model.coefficients}")


def main(city: str):
    logger.info(f"Starting AQI prediction training for {city}")

    spark = get_spark_session()

    df = load_training_data(spark, city)
    logger.info(f"Loaded {df.count()} records for training")

    df_features = prepare_features(df)
    logger.info(f"Prepared features: {df_features.count()} records after lagging")

    train_df, test_df = df_features.randomSplit([0.8, 0.2], seed=42)

    model = train_model(train_df)

    logger.info("Evaluating model on test data:")
    evaluate_model(model, test_df)

    model_path = f"./models/aqi_prediction_{city}"
    model.write().overwrite().save(model_path)
    logger.info(f"Model saved to {model_path}")

    spark.stop()
