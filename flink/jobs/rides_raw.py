from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:9092")
        .set_topics("rides")
        .set_group_id("flink-rides-raw")   # grupo novo
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    ds = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "rides-kafka-source",
    )

    # imprime exatamente a string que veio do Kafka
    ds.print()

    env.execute("rides-raw-job")


if __name__ == "__main__":
    main()
