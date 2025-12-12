# Data Lab

Ambiente local para experimentos de dados/streaming com Kafka, Flink, Spark, Airflow, Pinot e MinIO orquestrados via Docker Compose. Inclui um gerador de eventos para popular o Kafka e jobs de referência para consumo e escrita em um data lake Hudi.

## Pré-requisitos
- Docker e Docker Compose
- `make` (para usar os alvos prontos)

## Como subir
1) Construa a imagem customizada do Flink (inclui conectores Hudi/Kafka/S3):  
`make build_flink`

2) Levante a stack inteira:  
`docker compose up -d`

3) Opcional: inicie o gerador de dados que publica eventos no tópico `rides`:  
`docker compose up -d data-generator`

## Fluxos disponíveis
- `generator/producer.py`: gera corridas fictícias e envia para o tópico Kafka `rides`.
- `flink/jobs/rides_stream.py`: lê do Kafka e imprime os eventos parseados no stdout do TaskManager. Execute com `make submit_pyflink`.
- `flink/jobs/rides_hudi.py`: lê do Kafka e faz ingestão contínua para uma tabela Hudi em `s3a://hudi-lake/rides` (MinIO). Execute com `make submit_pyflink_hudi`.
- `flink/jobs/rides_sql.py`: exemplo com API de tabelas/SQL lendo o tópico `rides`.
- `flink/jobs/s3_test.py`: job batch escrevendo CSV em `s3a://hudi-lake/test` (MinIO) para validar acesso ao storage.

## Comandos úteis (makefile)
- `make build_flink`: reconstrói as imagens do JobManager/TaskManager com os conectores.
- `make recreate_flink`: recria apenas JobManager/TaskManager já com as imagens novas.
- `make submit_pyflink`: envia o job `rides_stream.py` para o JobManager.
- `make submit_pyflink_hudi`: envia o job `rides_hudi.py` para o JobManager.
- `make init_pyspark`: abre um `pyspark` conectado ao master (`spark://spark-master:7077`) já com jar do Hudi e acesso S3/MinIO configurados.

## Endpoints e credenciais
- Kafka UI: http://localhost:8084
- Flink Dashboard: http://localhost:8082
- Spark Master UI: http://localhost:8080
- Spark Worker UI: http://localhost:8081
- Airflow Webserver: http://localhost:8083 (usuário `admin`, senha `admin`)
- Pinot Controller UI: http://localhost:9000
- MinIO Console: http://localhost:9101 (chave `minio`, segredo `minio12345`)
- Endpoint S3 (MinIO): http://localhost:9100

## Estrutura rápida
- `docker-compose.yml`: definição completa dos serviços.
- `airflow/`: Dockerfile e pastas `dags/`, `plugins/`, `logs/` (vazias para você adicionar DAGs).
- `flink/`: Dockerfile customizado, configurações Hadoop e jobs Python em `jobs/`.
- `spark/`: jars adicionais (Hudi) montados nos contêineres Spark.
- `generator/`: produtor Kafka para gerar eventos de teste.

## Notas
- Os buckets e paths no MinIO são criados na primeira escrita (ex.: `hudi-lake`). Se preferir, crie-os antes via console do MinIO.
- Os serviços podem consumir mais memória (Spark + Flink + Pinot). Ajuste recursos ou suba apenas o que estiver usando via `docker compose up -d <servico>`.
