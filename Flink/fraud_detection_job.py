from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.connectors.file_system import FileSink, OutputFileConfig
from pyflink.common import Encoder

import json
from datetime import datetime

# =========================================================
# ENVIRONMENT
# =========================================================
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

# REQUIRED for S3 sinks
env.enable_checkpointing(10000)

# =========================================================
# KAFKA SOURCE (STRING ONLY)
# =========================================================
source = KafkaSource.builder() \
    .set_bootstrap_servers("localhost:9092") \
    .set_topics("fraud-events") \
    .set_group_id("flink-curated") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# =========================================================
# BUSINESS LOGIC (INLINE JSON PARSING)
# =========================================================
def is_fraud(json_str):
    event = json.loads(json_str)
    return event.get("amount", 0) > 50000

def is_valid(json_str):
    event = json.loads(json_str)
    return event.get("amount", 0) <= 50000

fraud_json = stream.filter(is_fraud)
valid_json = stream.filter(is_valid)

# =========================================================
# S3 PATHS
# =========================================================
date_partition = datetime.utcnow().strftime("%Y-%m-%d")

FRAUD_PATH = f"s3a://project-3-fraud-platform/curated/fraud_events/event_date={date_partition}"
VALID_PATH = f"s3a://project-3-fraud-platform/curated/valid_events/event_date={date_partition}"

# =========================================================
# FILE SINKS (STRING → UTF-8)
# =========================================================
fraud_sink = FileSink.for_row_format(
    FRAUD_PATH,
    Encoder.simple_string_encoder("UTF-8")
).with_output_file_config(
    OutputFileConfig.builder()
    .with_part_prefix("fraud")
    .with_part_suffix(".json")
    .build()
).build()

valid_sink = FileSink.for_row_format(
    VALID_PATH,
    Encoder.simple_string_encoder("UTF-8")
).with_output_file_config(
    OutputFileConfig.builder()
    .with_part_prefix("valid")
    .with_part_suffix(".json")
    .build()
).build()

# =========================================================
# WRITE
# =========================================================
fraud_json.sink_to(fraud_sink)
valid_json.sink_to(valid_sink)

# =========================================================
# EXECUTE
# =========================================================
env.execute("Kafka → Flink → S3 Curated JSON")