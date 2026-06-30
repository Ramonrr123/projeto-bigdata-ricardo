import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))

from pyspark.sql import functions as F

from configuracao_spark import caminho_lago_dados, criar_spark


def principal():
    spark = criar_spark("teste_resiliencia")
    caminho_base = caminho_lago_dados("processado/parquet/vendas")

    dados = spark.read.parquet(caminho_base)
    particoes = 16
    iteracoes = 5

    metricas = {
        "teste": "resiliencia",
        "particoes": particoes,
        "iteracoes": iteracoes,
        "detalhes_iteracoes": [],
        "tempos_segundos": {},
        "status": "sucesso",
    }

    print("Iniciando processamento de longa duração.")
    print("Interrompa um container spark-worker durante a execução.")
    print(f"Partições: {particoes} | Iterações: {iteracoes}\n")

    inicio_total = time.perf_counter()

    try:
        for indice in range(1, iteracoes + 1):
            print(f"--- Iteração {indice}/{iteracoes} ---")
            inicio = time.perf_counter()

            processado = (
                dados.repartition(particoes)
                .withColumn("valor_ajustado", F.col("valor") * F.lit(1.0 + indice * 0.01))
                .groupBy("categoria", "regiao", "data")
                .agg(
                    F.sum("valor_ajustado").alias("valor_total"),
                    F.count("transacao_id").alias("quantidade"),
                    F.stddev("valor_ajustado").alias("desvio"),
                )
            )

            quantidade_grupos = processado.count()
            tempo_iteracao = time.perf_counter() - inicio

            detalhe = {
                "iteracao": indice,
                "grupos_calculados": quantidade_grupos,
                "tempo_segundos": round(tempo_iteracao, 4),
            }
            metricas["detalhes_iteracoes"].append(detalhe)

            print(f"Iteração {indice} concluída em {tempo_iteracao:.2f}s | grupos={quantidade_grupos}")
            print(f"MARCO_ITERACAO={indice}")

        tempo_total = time.perf_counter() - inicio_total
        metricas["tempos_segundos"]["total"] = round(tempo_total, 4)
        metricas["tempos_segundos"]["media_por_iteracao"] = round(tempo_total / iteracoes, 4)

        print(f"\nProcessamento finalizado em {tempo_total:.2f}s")
    except Exception as erro:
        metricas["status"] = "falha"
        metricas["erro"] = str(erro)
        metricas["tempos_segundos"]["total_parcial"] = round(time.perf_counter() - inicio_total, 4)
        raise
    finally:
        spark.stop()
        print(f"METRICAS_JSON={json.dumps(metricas, ensure_ascii=False)}")


if __name__ == "__main__":
    principal()
