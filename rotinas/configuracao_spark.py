import os

from pyspark.sql import SparkSession


def criar_spark(nome_aplicacao):
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    chave_acesso = os.getenv("MINIO_ROOT_USER", "minioadmin")
    chave_secreta = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
    url_mestre = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")

    return (
        SparkSession.builder.appName(nome_aplicacao)
        .master(url_mestre)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", chave_acesso)
        .config("spark.hadoop.fs.s3a.secret.key", chave_secreta)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def caminho_lago_dados(caminho_relativo):
    balde = os.getenv("MINIO_BUCKET", "lago-dados")
    return f"s3a://{balde}/{caminho_relativo}"
