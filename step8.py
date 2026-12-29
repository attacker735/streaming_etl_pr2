import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, to_json, col, lit, struct, current_timestamp, unix_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, LongType

# --- Kafka из kafka-env.sh ---
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_USERNAME = os.environ["KAFKA_USERNAME"]
KAFKA_PASSWORD = os.environ["KAFKA_PASSWORD"]
KAFKA_INPUT_TOPIC = os.environ["KAFKA_INPUT_TOPIC"]
KAFKA_OUTPUT_TOPIC = os.environ["KAFKA_OUTPUT_TOPIC"]
KAFKA_GROUP_PREFIX = os.environ["KAFKA_GROUP_PREFIX"]

TRUSTSTORE_LOCATION = "/workspace/certs/kafka-truststore.jks"
TRUSTSTORE_PASSWORD = "changeit"

JAAS_CONFIG = (
    'org.apache.kafka.common.security.scram.ScramLoginModule required '
    f'username="{KAFKA_USERNAME}" password="{KAFKA_PASSWORD}";'
)

# --- PostgreSQL ---
PG_URL = "jdbc:postgresql://localhost:5432/de"
PG_USER = "jovyan"
PG_PASSWORD = "jovyan"
PG_DRIVER = "org.postgresql.Driver"


def kafka_common_options():
    return {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": JAAS_CONFIG,
        "kafka.ssl.truststore.location": TRUSTSTORE_LOCATION,
        "kafka.ssl.truststore.password": TRUSTSTORE_PASSWORD,
    }


def foreach_batch_function(df, epoch_id):
    # сохраняем df в памяти, чтобы не пересчитывать перед отправкой в Kafka
    df.persist()

    # 1) записываем df в PostgreSQL с полем feedback
    pg_df = df.withColumn("feedback", lit(None).cast("string"))
    pg_df.write \
        .format("jdbc") \
        .option("url", PG_URL) \
        .option("dbtable", "public.subscribers_feedback") \
        .option("user", PG_USER) \
        .option("password", PG_PASSWORD) \
        .option("driver", PG_DRIVER) \
        .mode("append") \
        .save()

    # 2) создаём df для отправки в Kafka: сериализация в JSON, без feedback
    kafka_df = df.select(
        to_json(struct(
            col("restaurant_id"),
            col("adv_campaign_id"),
            col("adv_campaign_content"),
            col("adv_campaign_owner"),
            col("adv_campaign_owner_contact"),
            col("adv_campaign_datetime_start"),
            col("adv_campaign_datetime_end"),
            col("client_id"),
            col("datetime_created"),
            col("trigger_datetime_created"),
        )).alias("value")
    )

    # 3) отправляем сообщения в результирующий топик Kafka
    kafka_df.write \
        .format("kafka") \
        .options(**kafka_common_options()) \
        .option("topic", KAFKA_OUTPUT_TOPIC) \
        .save()

    # 4) очищаем память от df
    df.unpersist()


spark = SparkSession.builder \
    .appName("Step8_JoinWritePostgresAndKafka") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

incoming_message_schema = StructType([
    StructField("restaurant_id", StringType(), True),
    StructField("adv_campaign_id", StringType(), True),
    StructField("adv_campaign_content", StringType(), True),
    StructField("adv_campaign_owner", StringType(), True),
    StructField("adv_campaign_owner_contact", StringType(), True),
    StructField("adv_campaign_datetime_start", LongType(), True),
    StructField("adv_campaign_datetime_end", LongType(), True),
    StructField("datetime_created", LongType(), True),
])

# --- Чтение потока из Kafka ---
raw_df = spark.readStream \
    .format("kafka") \
    .options(**kafka_common_options()) \
    .option("subscribe", KAFKA_INPUT_TOPIC) \
    .option("startingOffsets", "earliest") \
    .option("groupIdPrefix", KAFKA_GROUP_PREFIX) \
    .load()

# --- JSON -> плоский датафрейм ---
parsed_df = raw_df \
    .select(
        col("key").cast("string").alias("key"),
        from_json(col("value").cast("string"), incoming_message_schema).alias("data")
    ) \
    .select("key", "data.*")

# --- Фильтр по времени действия акции ---
current_timestamp_utc = unix_timestamp(current_timestamp())

filtered_read_stream_df = parsed_df.filter(
    (col("adv_campaign_datetime_start") <= current_timestamp_utc) &
    (col("adv_campaign_datetime_end") >= current_timestamp_utc)
)

# --- Статичные подписчики из PostgreSQL ---
subscribers_restaurant_df = spark.read \
    .format("jdbc") \
    .option("url", PG_URL) \
    .option("driver", PG_DRIVER) \
    .option("dbtable", "public.subscribers_restaurants") \
    .option("user", PG_USER) \
    .option("password", PG_PASSWORD) \
    .load() \
    .select("restaurant_id", "client_id")

# --- JOIN + trigger_datetime_created ---
result_df = filtered_read_stream_df \
    .join(subscribers_restaurant_df, on="restaurant_id", how="inner") \
    .withColumn("trigger_datetime_created", unix_timestamp(current_timestamp()).cast("int")) \
    .select(
        "restaurant_id",
        "adv_campaign_id",
        "adv_campaign_content",
        "adv_campaign_owner",
        "adv_campaign_owner_contact",
        "adv_campaign_datetime_start",
        "adv_campaign_datetime_end",
        "datetime_created",
        "client_id",
        "trigger_datetime_created",
    )

# --- Запуск стрима с двумя стоками ---
result_df.writeStream \
    .foreachBatch(foreach_batch_function) \
    .option("checkpointLocation", "/workspace/checkpoints/step8") \
    .trigger(processingTime="10 seconds") \
    .start() \
    .awaitTermination()