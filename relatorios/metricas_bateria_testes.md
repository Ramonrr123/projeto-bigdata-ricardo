# Relatório de Métricas — Bateria de Testes Big Data

> Gerado em: **2026-06-30 08:25:05**
> Status geral: **concluido**

---

## 1. Contexto do Projeto

Cada container Docker simula um no independente na rede bigdata. Docker Desktop executa os containers dentro de uma VM Linux (WSL2).

| Nó | Container | Papel |
|----|-----------|-------|
| no-1 | `spark-master` | Coordenador Spark |
| no-2 | `spark-worker` | Executor de processamento |
| no-3 | `minio` | Armazenamento distribuido (Data Lake) |

### 1.1 Funções auxiliares compartilhadas

| Função | Arquivo |
|--------|---------|
| `configuracao_spark.criar_spark()` | `rotinas/configuracao_spark.py` |
| `configuracao_spark.caminho_lago_dados()` | `rotinas/configuracao_spark.py` |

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

**Arquivo:** `rotinas/ingestao_conversao.py`

| Métrica | Valor | Função |
|---------|-------|--------|
| Status | sucesso | `principal()` |
| Total de registros | 10000 | `principal()` |
| Tempo leitura CSV (s) | 10.9414 | `principal()` |
| Tempo escrita CSV no lago (s) | 7.1 | `principal()` |
| Tempo escrita JSON (s) | 1.1615 | `principal()` |
| Tempo escrita Parquet (s) | 1.7792 | `principal()` |
| **Tempo total (s)** | **22.9226** | `principal()` |

---

## 4. Teste 2 — Adição de Nós (Escalabilidade)

**Arquivo:** `rotinas/teste_escalabilidade.py`

### 4.1 Com 1 Worker

| Métrica | Valor | Função |
|---------|-------|--------|
| Status | sucesso | `principal()` |
| Workers ativos | 1 | `executar_agregacao()` |
| Grupos calculados | 25 | `executar_agregacao()` |
| Tempo leitura (s) | 10.8142 | `executar_agregacao()` |
| Tempo agregação (s) | 3.9928 | `executar_agregacao()` |
| Tempo total (s) | 14.807 | `executar_agregacao()` |

### 4.2 Com 2 Workers

| Métrica | Valor | Função |
|---------|-------|--------|
| Status | sucesso | `principal()` |
| Workers ativos | 2 | `executar_agregacao()` |
| Grupos calculados | 25 | `executar_agregacao()` |
| Tempo leitura (s) | 13.856 | `executar_agregacao()` |
| Tempo agregação (s) | 18.3795 | `executar_agregacao()` |
| Tempo total (s) | 32.2355 | `executar_agregacao()` |

### 4.3 Com 3 Workers

| Métrica | Valor | Função |
|---------|-------|--------|
| Status | sucesso | `principal()` |
| Workers ativos | 3 | `executar_agregacao()` |
| Grupos calculados | 25 | `executar_agregacao()` |
| Tempo leitura (s) | 53.5505 | `executar_agregacao()` |
| Tempo agregação (s) | 15.3394 | `executar_agregacao()` |
| Tempo total (s) | 68.8898 | `executar_agregacao()` |


### 4.4 Análise — Adição de Nós

| Comparação | Tempo base (s) | Tempo comparado (s) | Variação (%) | Função de origem |
|------------|----------------|---------------------|--------------|------------------|
| 1 → 2 workers | 3.9928 | 18.3795 | -360.32 | `executar_agregacao()` |
| 2 → 3 workers | 18.3795 | 15.3394 | 16.54 | `executar_agregacao()` |

---

## 5. Teste 3 — Remoção de Nós

**Arquivo:** `rotinas/teste_escalabilidade.py`

### 5.1 Após remoção (2 → 1 workers)

| Métrica | Valor | Função |
|---------|-------|--------|
| Status | sucesso | `principal()` |
| Workers ativos | 1 | `executar_agregacao()` |
| Grupos calculados | 25 | `executar_agregacao()` |
| Tempo leitura (s) | 9.3081 | `executar_agregacao()` |
| Tempo agregação (s) | 7.1092 | `executar_agregacao()` |
| Tempo total (s) | 16.4173 | `executar_agregacao()` |


### 5.2 Análise — Remoção de Nós

| Comparação | Tempo com 2 workers (s) | Tempo após remoção (s) | Variação (%) | Função de origem |
|------------|-------------------------|------------------------|--------------|------------------|
| 2 → 1 workers | 18.3795 | 7.1092 | 61.32 | `executar_agregacao()` |

---

## 6. Teste 4 — Resiliência (Falha de Nó)

**Arquivo:** `rotinas/teste_resiliencia.py`

| Métrica | Valor | Função |
|---------|-------|--------|
| Status | sucesso | `principal()` |
| Worker interrompido | b29f0260b8de | `executar_bateria_testes.ps1` |
| Tempo total (s) | 26.1548 | `principal()` |
| Tempo médio por iteração (s) | 5.231 | `principal()` |

### 6.1 Detalhamento por Iteração

| Iteração | Grupos calculados | Tempo (s) | Função |
|----------|-------------------|-----------|--------|
| 1 | 6063 | 22.2455 | `principal()` |
| 2 | 6063 | 1.2684 | `principal()` |
| 3 | 6063 | 1.0396 | `principal()` |
| 4 | 6063 | 0.8501 | `principal()` |
| 5 | 6063 | 0.7508 | `principal()` |

---

## 7. Top 5 Agregações

| Categoria | Região | Valor Total | Valor Médio | Transações | Função |
|-----------|--------|-------------|-------------|------------|--------|
| alimentos | centro | 1148212.81 | 2651.76 | 433 | `executar_agregacao()` |
| moveis | sul | 1072613.01 | 2494.45 | 430 | `executar_agregacao()` |
| moveis | norte | 1066337.36 | 2497.28 | 427 | `executar_agregacao()` |
| moveis | leste | 1048176.8 | 2507.6 | 418 | `executar_agregacao()` |
| livros | centro | 1044425.08 | 2440.25 | 428 | `executar_agregacao()` |

---

## 8. Conclusões

| Aspecto | Resultado | Função principal |
|---------|-----------|------------------|
| Ingestão multi-formato | sucesso | `principal()` |
| Escalabilidade | Variação 1→2: -360.32% | `executar_agregacao()` |
| Remoção de nós | Variação 2→1: 61.32% | `executar_agregacao()` |
| Tolerância a falhas | sucesso | `principal()` |

---

## 9. Observações

Bateria executada com sucesso.
