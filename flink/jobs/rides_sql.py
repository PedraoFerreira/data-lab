from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Aponta para o JAR do conector Kafka
    t_env.get_config().get_configuration().set_string(
        "pipeline.jars",
        "file:///opt/flink/lib/flink-connector-kafka-3.2.0-1.19.jar"
    )

    t_env.execute_sql("""
        CREATE TABLE rides (
            ride_id INT,
            user_id INT,
            city STRING,
            `value` DOUBLE,
            ts STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'rides',
            'properties.bootstrap.servers' = 'kafka:9092',
            'properties.group.id' = 'flink-rides-sql',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    # Stream de leitura
    t_env.execute_sql("SELECT * FROM rides").print()


if __name__ == "__main__":
    main()
