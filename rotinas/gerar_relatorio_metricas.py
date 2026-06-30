import json
import sys
from pathlib import Path

FUNCOES = {
    "ingestao": {
        "script": "rotinas/ingestao_conversao.py",
        "status": "principal()",
        "total_registros": "principal()",
        "leitura_csv": "principal()",
        "escrita_csv_lago": "principal()",
        "escrita_json": "principal()",
        "escrita_parquet": "principal()",
        "total": "principal()",
    },
    "escalabilidade": {
        "script": "rotinas/teste_escalabilidade.py",
        "status": "principal()",
        "workers_ativos": "executar_agregacao()",
        "grupos_calculados": "executar_agregacao()",
        "leitura": "executar_agregacao()",
        "agregacao": "executar_agregacao()",
        "total": "executar_agregacao()",
        "top_5_agregacoes": "executar_agregacao()",
    },
    "resiliencia": {
        "script": "rotinas/teste_resiliencia.py",
        "status": "principal()",
        "total": "principal()",
        "media_por_iteracao": "principal()",
        "tempo_iteracao": "principal()",
        "grupos_calculados": "principal()",
    },
    "configuracao": {
        "criar_spark": "configuracao_spark.criar_spark()",
        "caminho_lago_dados": "configuracao_spark.caminho_lago_dados()",
    },
}


def valor(dados, *chaves, padrao="—"):
    atual = dados
    for chave in chaves:
        if not isinstance(atual, dict) or chave not in atual or atual[chave] is None:
            return padrao
        atual = atual[chave]
    return atual


def tempo_agregacao(dados, chave):
    resultado = valor(dados, chave, "tempos_segundos", "agregacao", padrao=None)
    return None if resultado in (None, "—") else float(resultado)


def calcular_variacao(tempo_base, tempo_comparado):
    if tempo_base is None or tempo_comparado is None or tempo_base <= 0:
        return None, None
    variacao = round(((tempo_base - tempo_comparado) / tempo_base) * 100, 2)
    speedup = round(tempo_base / tempo_comparado, 2) if tempo_comparado > 0 else None
    return variacao, speedup


def linha(nome, val, funcao):
    return f"| {nome} | {val} | `{funcao}` |"


def bloco_escalabilidade(dados, chave, titulo, funcoes):
    return f"""### {titulo}

| Métrica | Valor | Função |
|---------|-------|--------|
{linha("Status", valor(dados, chave, "status"), funcoes["status"])}
{linha("Workers ativos", valor(dados, chave, "workers_ativos"), funcoes["workers_ativos"])}
{linha("Grupos calculados", valor(dados, chave, "grupos_calculados"), funcoes["grupos_calculados"])}
{linha("Tempo leitura (s)", valor(dados, chave, "tempos_segundos", "leitura"), funcoes["leitura"])}
{linha("Tempo agregação (s)", valor(dados, chave, "tempos_segundos", "agregacao"), funcoes["agregacao"])}
{linha("Tempo total (s)", valor(dados, chave, "tempos_segundos", "total"), funcoes["total"])}
"""


def gerar_markdown(dados):
    fi = FUNCOES["ingestao"]
    fe = FUNCOES["escalabilidade"]
    fr = FUNCOES["resiliencia"]
    fc = FUNCOES["configuracao"]

    t1 = tempo_agregacao(dados, "escalabilidade_1_worker")
    t2 = tempo_agregacao(dados, "escalabilidade_2_workers")
    t3 = tempo_agregacao(dados, "escalabilidade_3_workers")
    t_rem = tempo_agregacao(dados, "remocao_no_2_para_1")

    var_1_2, speed_1_2 = calcular_variacao(t1, t2)
    var_2_3, speed_2_3 = calcular_variacao(t2, t3)
    var_2_rem, speed_2_rem = calcular_variacao(t2, t_rem)

    top_5 = valor(dados, "escalabilidade_2_workers", "top_5_agregacoes", padrao=[]) or []
    iteracoes = valor(dados, "resiliencia", "detalhes_iteracoes", padrao=[]) or []

    linhas_top = []
    if isinstance(top_5, list) and top_5:
        linhas_top.append("| Categoria | Região | Valor Total | Valor Médio | Transações | Função |")
        linhas_top.append("|-----------|--------|-------------|-------------|------------|--------|")
        for item in top_5:
            linhas_top.append(
                f"| {item.get('categoria', '—')} | {item.get('regiao', '—')} | "
                f"{item.get('valor_total', '—')} | {item.get('valor_medio', '—')} | "
                f"{item.get('total_transacoes', '—')} | `{fe['top_5_agregacoes']}` |"
            )
    else:
        linhas_top.append("_Sem dados disponíveis._")

    linhas_iter = []
    if isinstance(iteracoes, list) and iteracoes:
        linhas_iter.append("| Iteração | Grupos calculados | Tempo (s) | Função |")
        linhas_iter.append("|----------|-------------------|-----------|--------|")
        for item in iteracoes:
            linhas_iter.append(
                f"| {item.get('iteracao', '—')} | {item.get('grupos_calculados', '—')} | "
                f"{item.get('tempo_segundos', '—')} | `{fr['tempo_iteracao']}` |"
            )
    else:
        linhas_iter.append("_Sem dados disponíveis._")

    topologia = dados.get("topologia", {})
    nos = topologia.get("nos", [])

    linhas_nos = []
    if nos:
        linhas_nos.append("| Nó | Container | Papel |")
        linhas_nos.append("|----|-----------|-------|")
        for no in nos:
            linhas_nos.append(f"| {no.get('id', '—')} | `{no.get('container', '—')}` | {no.get('papel', '—')} |")
    else:
        linhas_nos.append("_Topologia não registrada._")

    return f"""# Relatório de Métricas — Bateria de Testes Big Data

> Gerado em: **{dados.get('data_execucao', '—')}**
> Status geral: **{dados.get('status_geral', '—')}**

---

## 1. Contexto do Projeto

{topologia.get('descricao', 'Ambiente Big Data local com Docker e múltiplos nós.')}

{chr(10).join(linhas_nos)}

### 1.1 Funções auxiliares compartilhadas

| Função | Arquivo |
|--------|---------|
| `{fc['criar_spark']}` | `rotinas/configuracao_spark.py` |
| `{fc['caminho_lago_dados']}` | `rotinas/configuracao_spark.py` |

---

## 2. Fluxo de Dados

```mermaid
flowchart LR
    CSV[dados/bruto/vendas.csv]
    ING[ingestao_conversao.py - principal]
    MINIO[(MinIO)]
    ESC[teste_escalabilidade.py - executar_agregacao]
    RES[teste_resiliencia.py - principal]
    REL[metricas_bateria_testes.md]

    CSV --> ING --> MINIO --> ESC --> REL
    MINIO --> RES --> REL
```

---

## 3. Teste 1 — Ingestão e Conversão

**Arquivo:** `{fi['script']}`

| Métrica | Valor | Função |
|---------|-------|--------|
{linha("Status", valor(dados, "ingestao", "status"), fi["status"])}
{linha("Total de registros", valor(dados, "ingestao", "total_registros"), fi["total_registros"])}
{linha("Tempo leitura CSV (s)", valor(dados, "ingestao", "tempos_segundos", "leitura_csv"), fi["leitura_csv"])}
{linha("Tempo escrita CSV no lago (s)", valor(dados, "ingestao", "tempos_segundos", "escrita_csv_lago"), fi["escrita_csv_lago"])}
{linha("Tempo escrita JSON (s)", valor(dados, "ingestao", "tempos_segundos", "escrita_json"), fi["escrita_json"])}
{linha("Tempo escrita Parquet (s)", valor(dados, "ingestao", "tempos_segundos", "escrita_parquet"), fi["escrita_parquet"])}
{linha("**Tempo total (s)**", f"**{valor(dados, 'ingestao', 'tempos_segundos', 'total')}**", fi["total"])}

---

## 4. Teste 2 — Adição de Nós (Escalabilidade)

**Arquivo:** `{fe['script']}`

{bloco_escalabilidade(dados, "escalabilidade_1_worker", "4.1 Com 1 Worker", fe)}
{bloco_escalabilidade(dados, "escalabilidade_2_workers", "4.2 Com 2 Workers", fe)}
{bloco_escalabilidade(dados, "escalabilidade_3_workers", "4.3 Com 3 Workers", fe)}

### 4.4 Análise — Adição de Nós

| Comparação | Tempo base (s) | Tempo comparado (s) | Variação (%) | Função de origem |
|------------|----------------|---------------------|--------------|------------------|
| 1 → 2 workers | {t1 if t1 is not None else '—'} | {t2 if t2 is not None else '—'} | {var_1_2 if var_1_2 is not None else '—'} | `{fe['agregacao']}` |
| 2 → 3 workers | {t2 if t2 is not None else '—'} | {t3 if t3 is not None else '—'} | {var_2_3 if var_2_3 is not None else '—'} | `{fe['agregacao']}` |

---

## 5. Teste 3 — Remoção de Nós

**Arquivo:** `{fe['script']}`

{bloco_escalabilidade(dados, "remocao_no_2_para_1", "5.1 Após remoção (2 → 1 workers)", fe)}

### 5.2 Análise — Remoção de Nós

| Comparação | Tempo com 2 workers (s) | Tempo após remoção (s) | Variação (%) | Função de origem |
|------------|-------------------------|------------------------|--------------|------------------|
| 2 → 1 workers | {t2 if t2 is not None else '—'} | {t_rem if t_rem is not None else '—'} | {var_2_rem if var_2_rem is not None else '—'} | `{fe['agregacao']}` |

---

## 6. Teste 4 — Resiliência (Falha de Nó)

**Arquivo:** `{fr['script']}`

| Métrica | Valor | Função |
|---------|-------|--------|
{linha("Status", valor(dados, "resiliencia", "status"), fr["status"])}
{linha("Worker interrompido", dados.get("worker_interrompido", "—"), "executar_bateria_testes.ps1")}
{linha("Tempo total (s)", valor(dados, "resiliencia", "tempos_segundos", "total"), fr["total"])}
{linha("Tempo médio por iteração (s)", valor(dados, "resiliencia", "tempos_segundos", "media_por_iteracao"), fr["media_por_iteracao"])}

### 6.1 Detalhamento por Iteração

{chr(10).join(linhas_iter)}

---

## 7. Top 5 Agregações

{chr(10).join(linhas_top)}

---

## 8. Conclusões

| Aspecto | Resultado | Função principal |
|---------|-----------|------------------|
| Ingestão multi-formato | {valor(dados, "ingestao", "status")} | `{fi['status']}` |
| Escalabilidade | Variação 1→2: {var_1_2 if var_1_2 is not None else '—'}% | `{fe['agregacao']}` |
| Remoção de nós | Variação 2→1: {var_2_rem if var_2_rem is not None else '—'}% | `{fe['agregacao']}` |
| Tolerância a falhas | {valor(dados, "resiliencia", "status")} | `{fr['status']}` |

---

## 9. Observações

{dados.get('observacao', '—')}
"""


def principal():
    if len(sys.argv) < 2:
        print("Uso: python gerar_relatorio_metricas.py <caminho_json>")
        sys.exit(1)

    caminho_json = Path(sys.argv[1])
    dados = json.loads(caminho_json.read_text(encoding="utf-8-sig"))

    caminho_md = caminho_json.parent / "metricas_bateria_testes.md"
    caminho_md.write_text(gerar_markdown(dados), encoding="utf-8")

    print(f"Relatorio gerado: {caminho_md}")


if __name__ == "__main__":
    principal()
