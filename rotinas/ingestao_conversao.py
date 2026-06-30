import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))

from configuracao_spark import caminho_lago_dados, criar_spark


def principal():
    csv_local = "/opt/dados/bruto/vendas.csv"
    csv_lago = caminho_lago_dados("bruto/csv/vendas")
    json_lago = caminho_lago_dados("processado/json/vendas")
    parquet_lago = caminho_lago_dados("processado/parquet/vendas")

    metricas = {
        "teste": "ingestao_conversao",
        "arquivo_origem": csv_local,
        "destinos": {
            "csv": csv_lago,
            "json": json_lago,
            "parquet": parquet_lago,
        },
        "tempos_segundos": {},
        "total_registros": 0,
        "status": "sucesso",
    }

    inicio_total = time.perf_counter()
    spark = criar_spark("ingestao_conversao")

    try:
        inicio_leitura = time.perf_counter()
        dados = spark.read.option("header", True).option("inferSchema", True).csv(csv_local)
        total_registros = dados.count()
        metricas["tempos_segundos"]["leitura_csv"] = round(time.perf_counter() - inicio_leitura, 4)
        metricas["total_registros"] = total_registros

        inicio_csv = time.perf_counter()
        dados.write.mode("overwrite").option("header", True).csv(csv_lago)
        metricas["tempos_segundos"]["escrita_csv_lago"] = round(time.perf_counter() - inicio_csv, 4)

        inicio_json = time.perf_counter()
        dados.write.mode("overwrite").json(json_lago)
        metricas["tempos_segundos"]["escrita_json"] = round(time.perf_counter() - inicio_json, 4)

        inicio_parquet = time.perf_counter()
        dados.write.mode("overwrite").parquet(parquet_lago)
        metricas["tempos_segundos"]["escrita_parquet"] = round(time.perf_counter() - inicio_parquet, 4)

        metricas["tempos_segundos"]["total"] = round(time.perf_counter() - inicio_total, 4)

        print(f"Registros processados: {total_registros}")
        print(f"CSV:     {csv_lago}")
        print(f"JSON:    {json_lago}")
        print(f"Parquet: {parquet_lago}")
        print(f"Tempo total: {metricas['tempos_segundos']['total']}s")
    except Exception as erro:
        metricas["status"] = "falha"
        metricas["erro"] = str(erro)
        raise
    finally:
        spark.stop()
        print(f"METRICAS_JSON={json.dumps(metricas, ensure_ascii=False)}")


if __name__ == "__main__":
    principal()
