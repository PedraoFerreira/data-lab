from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    # 👇 Troca para batch mode
    env_settings = EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(env_settings)

    conf = t_env.get_config().get_configuration()

    conf.set_string("fs.s3a.endpoint", "http://minio:9000")
    conf.set_string("fs.s3a.access.key", "minio")  
    conf.set_string("fs.s3a.secret.key", "minio12345") 
    conf.set_string("fs.s3a.path.style.access", "true")
    conf.set_string("fs.s3a.connection.ssl.enabled", "false")
    conf.set_string("fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    t_env.execute_sql("""
        CREATE TABLE s3_test (
            id INT,
            txt STRING
        ) WITH (
            'connector' = 'filesystem',
            'path' = 's3a://hudi-lake/test',
            'format' = 'csv'
        )
    """)

    # Em batch, o Flink faz o job, escreve e termina limpinho
    t_env.execute_sql("""
        INSERT INTO s3_test
        VALUES (1, 'hello'), (2, 'world')
    """).wait()


if __name__ == "__main__":
    main()
