import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))

from pyspark.sql import functions as F

from configuracao_spark import caminho_lago_dados, criar_spark


def executar_agregacao(spark, formato_origem, quantidade_workers_esperada):
    caminho_base = caminho_lago_dados(f"processado/{formato_origem}/vendas")

    inicio_leitura = time.perf_counter()
    dados = spark.read.format(formato_origem).load(caminho_base)
    dados = dados.repartition(8)
    tempo_leitura = time.perf_counter() - inicio_leitura

    resultado = (
        dados.groupBy("categoria", "regiao")
        .agg(
            F.count("transacao_id").alias("total_transacoes"),
            F.sum("valor").alias("valor_total"),
            F.avg("valor").alias("valor_medio"),
            F.max("valor").alias("valor_maximo"),
        )
        .orderBy(F.desc("valor_total"))
    )

    inicio_agregacao = time.perf_counter()
    linhas = resultado.collect()
    tempo_agregacao = time.perf_counter() - inicio_agregacao

    try:
        executores = spark.sparkContext.statusTracker().getExecutorInfos()
        quantidade_workers = len([e for e in executores if e.executorId != "driver"])
    except AttributeError:
        quantidade_workers = quantidade_workers_esperada

    top_5 = [
        {
            "categoria": linha["categoria"],
            "regiao": linha["regiao"],
            "valor_total": round(float(linha["valor_total"]), 2),
            "valor_medio": round(float(linha["valor_medio"]), 2),
            "total_transacoes": int(linha["total_transacoes"]),
        }
        for linha in linhas[:5]
    ]

    print(f"Formato: {formato_origem}")
    print(f"Workers ativos: {quantidade_workers}")
    print(f"Tempo de leitura: {tempo_leitura:.2f}s")
    print(f"Tempo de agregação: {tempo_agregacao:.2f}s")
    print(f"Grupos calculados: {len(linhas)}")
    print("Top 5 categorias por região:")
    for linha in top_5:
        print(
            f"  {linha['categoria']} | {linha['regiao']} | "
            f"total={linha['valor_total']:.2f} | média={linha['valor_medio']:.2f}"
        )

    return {
        "formato_origem": formato_origem,
        "workers_esperados": quantidade_workers_esperada,
        "workers_ativos": quantidade_workers,
        "grupos_calculados": len(linhas),
        "tempos_segundos": {
            "leitura": round(tempo_leitura, 4),
            "agregacao": round(tempo_agregacao, 4),
            "total": round(tempo_leitura + tempo_agregacao, 4),
        },
        "top_5_agregacoes": top_5,
    }


def principal():
    formato_origem = sys.argv[1] if len(sys.argv) > 1 else "parquet"
    quantidade_workers_esperada = int(sys.argv[2]) if len(sys.argv) > 2 else 0

    metricas = {
        "teste": "escalabilidade",
        "formato_origem": formato_origem,
        "workers_esperados": quantidade_workers_esperada,
        "status": "sucesso",
    }

    spark = criar_spark("teste_escalabilidade")

    try:
        resultado = executar_agregacao(spark, formato_origem, quantidade_workers_esperada)
        metricas.update(resultado)
        print(f"\nRESULTADO={resultado['tempos_segundos']['agregacao']:.4f}")
    except Exception as erro:
        metricas["status"] = "falha"
        metricas["erro"] = str(erro)
        raise
    finally:
        spark.stop()
        print(f"METRICAS_JSON={json.dumps(metricas, ensure_ascii=False)}")


if __name__ == "__main__":
    principal()
