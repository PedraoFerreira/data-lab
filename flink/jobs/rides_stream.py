import json
import logging
import sys

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import WatermarkStrategy


def main(env):
    # Kafka Source lendo o tópico rides
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:9092")
        .set_topics("rides")
        .set_group_id("flink-rides-consumer")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # DataStream básico
    ds = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "rides-kafka-source",
    )

    #print(ds)

    # Converter tudo para string evita o erro
    parsed = ds.map(
        lambda s: {k: str(v) for k, v in json.loads(s).items()},
        output_type=Types.MAP(Types.STRING(), Types.STRING()),
    )

    # Alternativamente, mapear para uma ROW com tipos corretos:
    #parsed = ds.map(
    #    lambda s: (
    #        json.loads(s)["ride_id"],
    #        json.loads(s)["user_id"],
    #        json.loads(s)["city"],
    #        json.loads(s)["value"],
    #        json.loads(s)["ts"]
    #    ),
    #    output_type=Types.ROW([
    #        Types.INT(),       # ride_id
    #        Types.INT(),       # user_id
    #        Types.STRING(),    # city
    #        Types.FLOAT(),     # value
    #        Types.STRING()     # ts
    #    ])
    #)

    # Imprime no stdout do TaskManager
    parsed.print()

    env.execute("rides-stream-job")


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.add_jars("file:////opt/flink/lib/flink-connector-kafka-3.2.0-1.19.jar")
    env.set_parallelism(1)

    main(env)
