build_flink: docker compose build --no-cache flink-jobmanager flink-taskmanager

submit_pyflink: docker exec -it flink-jobmanager ./bin/flink run -py /opt/flink-jobs/rides_stream.py 

submit_pyflink_hudi: docker exec -it flink-jobmanager ./bin/flink run -py /opt/flink-jobs/rides_hudi.py

recreate_flink: docker compose up -d --force-recreate flink-jobmanager flink-taskmanager

init_pyspark: docker exec -it spark-master /opt/spark/bin/pyspark \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  --jars /opt/hudi-jars/hudi-spark3.5-bundle_2.12-1.1.0.jar \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minio \
  --conf spark.hadoop.fs.s3a.secret.key=minio12345 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem

# https://hudi.apache.org/docs/next/quick-start-guide/