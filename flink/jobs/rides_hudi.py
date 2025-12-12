from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    # Ambiente de streaming
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    conf = t_env.get_config().get_configuration()

    conf.set_string("execution.checkpointing.interval", "30 s")
    conf.set_string("execution.checkpointing.mode", "EXACTLY_ONCE")
    conf.set_string("state.checkpoints.dir", "file:///tmp/flink-checkpoints")
    conf.set_string("state.savepoints.dir", "file:///tmp/flink-savepoints")

    # ======================================================================
    # 1) Tabela de origem: Kafka topic 'rides'
    # ======================================================================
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
            'properties.group.id' = 'flink-rides-hudi-consumer',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    # ======================================================================
    # 2) Tabela Hudi: path s3a://hudi-lake/rides (compatível com AWS naming)
    # ======================================================================
    t_env.execute_sql("""
        CREATE TABLE rides_hudi (
            ride_id INT,
            user_id INT,
            city STRING,
            `value` DOUBLE,
            ts STRING,
            PRIMARY KEY (ride_id) NOT ENFORCED
        )
        PARTITIONED BY (city)
        WITH (
            'connector' = 'hudi',
            'path' = 's3a://hudi-lake/rides',
            'table.type' = 'COPY_ON_WRITE',
            'hoodie.datasource.write.recordkey.field' = 'ride_id',
            'hoodie.datasource.write.precombine.field' = 'ts',
            'hoodie.datasource.write.operation' = 'upsert',
            'write.tasks' = '1',
            'compaction.async.enabled' = 'true',
            'compaction.schedule.enabled' = 'true',
            'changelog.enabled' = 'false',
            'hive_sync.enabled' = 'false',
            'hoodie.write.concurrency.mode' = 'single_writer',
            'hoodie.cleaner.policy.failed.writes' = 'LAZY',
            'hoodie.write.lock.provider' = 'org.apache.hudi.client.transaction.lock.InProcessLockProvider'
        )
    """)

#'write.metadata.enabled' = 'false',
#           'hoodie.metadata.enable' = 'false',


    # ======================================================================
    # 3) Ingestão contínua: Kafka -> Hudi (no MinIO)
    # ======================================================================
    t_env.execute_sql("""
        INSERT INTO rides_hudi
        SELECT ride_id, user_id, city, `value`, ts
        FROM rides
    """)

    # o INSERT já dispara e mantém o job rodando


if __name__ == "__main__":
    main()
