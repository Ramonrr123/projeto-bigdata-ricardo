# projeto-bigdata-ricardo

Ambiente local de Big Data distribuído com **Docker**, capaz de armazenar e processar dados em **CSV, JSON e Parquet**, com testes de escalabilidade, remoção de nós e resiliência.

## Objetivos do projeto

| Requisito | Implementação |
|-----------|---------------|
| Ambiente Big Data local com Docker | `infraestrutura/docker-compose.yml` |
| 2 ou 3 máquinas / VMs | 3 nós em containers isolados + workers escaláveis (1 a 3) |
| Armazenar CSV, JSON, Parquet | MinIO + `ingestao_conversao.py` |
| Processar os formatos | Spark lê Parquet/JSON e executa agregações |
| Teste de adição de nós | Benchmark com 1, 2 e 3 workers |
| Teste de remoção de nós | Benchmark com 2 workers, depois escala para 1 |
| Teste de resiliência | `docker stop` em worker durante job longo |
| Arquitetura, fluxo e desempenho | Diagramas abaixo + `relatorios/metricas_bateria_testes.md` |

## Topologia — 3 nós (máquinas virtuais lógicas)

Cada container Docker é um nó independente na rede `bigdata`:

| Nó | Container | Papel |
|----|-----------|-------|
| Nó 1 | `spark-master` | Coordenador do cluster Spark |
| Nó 2 | `spark-worker` (instância 1) | Processamento distribuído |
| Nó 3 | `minio` | Armazenamento distribuído (Data Lake S3) |

Workers adicionais (`spark-worker` instâncias 2 e 3) simulam a **adição de nós** de processamento:

```powershell
docker compose up -d --scale spark-worker=3   # adiciona nós
docker compose up -d --scale spark-worker=1   # remove nós
```

## Arquitetura

```mermaid
flowchart TB
    subgraph vm [VM Linux - WSL2 / Docker Desktop]
        subgraph rede [Rede bigdata]
            MESTRE[Nó 1 - spark-master]
            W1[Nó 2 - spark-worker]
            W2[spark-worker extra]
            W3[spark-worker extra]
            MINIO[Nó 3 - minio]
        end
    end

    MESTRE --> W1
    MESTRE --> W2
    MESTRE --> W3
    W1 --> MINIO
    W2 --> MINIO
    W3 --> MINIO
```

## Fluxo de Dados

```mermaid
flowchart LR
    CSV[dados/bruto/vendas.csv]
    ING[ingestao_conversao.py]
    LAKE[(MinIO - lago-dados)]
    PARQ[Parquet processado]
    SPARK[Spark Master + Workers]
    AGG[Agregações e testes]
    REL[relatorios/metricas_bateria_testes.md]

    CSV -->|leitura| ING
    ING -->|CSV JSON Parquet| LAKE
    LAKE --> PARQ
    PARQ -->|leitura distribuída| SPARK
    SPARK --> AGG
    AGG --> REL
```

## Estrutura do Repositório

```
projeto-bigdata-ricardo/
├── infraestrutura/
│   ├── docker-compose.yml
│   ├── .env.example
│   └── executar_bateria_testes.ps1
├── rotinas/
│   ├── configuracao_spark.py
│   ├── ingestao_conversao.py
│   ├── teste_escalabilidade.py
│   ├── teste_resiliencia.py
│   └── gerar_relatorio_metricas.py
├── dados/
│   ├── bruto/vendas.csv
│   └── metadados.json
├── relatorios/
│   ├── metricas_bateria_testes.md
│   └── metricas_bateria_testes.json
└── README.md
```

## Pré-requisitos

- Docker Desktop (com WSL2)
- Git
- Python 3 (para gerar relatório)

## Configuração e execução

```powershell
cd infraestrutura
copy .env.example .env
docker compose up -d --scale spark-worker=2
```

| Serviço | URL |
|---------|-----|
| Spark Master UI | http://localhost:8080 |
| MinIO Console | http://localhost:9001 |

Credenciais MinIO: `minioadmin` / `minioadmin123`

### Bateria completa de testes (recomendado)

```powershell
cd ..
.\infraestrutura\executar_bateria_testes.ps1
```

Executa automaticamente: ingestão, escalabilidade (1/2/3 workers), remoção de nó e resiliência. Gera `relatorios/metricas_bateria_testes.md`.

## Resultados dos Testes

| Cenário | Workers | Tempo agregação (s) | Variação vs anterior |
|---------|---------|---------------------|----------------------|
| Base | 1 | 3,99 | — |
| Adição de 1 nó | 2 | 18,38 | -360% (mais lento) |
| Adição de 2 nós | 3 | 15,34 | +16,6% vs 2 workers |
| Remoção de 1 nó (2→1) | 1 | 7,11 | +61,3% mais rápido que com 2 |
| Resiliência (falha) | 2→1 | 26,15s total | Job concluído com sucesso |

> Relatório completo: `relatorios/metricas_bateria_testes.md` (gerado em 30/06/2026)

## Testes individuais

### Ingestão (CSV → JSON → Parquet)

```powershell
docker compose exec spark-master spark-submit `
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 `
  /opt/rotinas/ingestao_conversao.py
```

### Escalabilidade

```powershell
docker compose up -d --scale spark-worker=1
docker compose exec spark-master spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 /opt/rotinas/teste_escalabilidade.py parquet 1

docker compose up -d --scale spark-worker=3
docker compose exec spark-master spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 /opt/rotinas/teste_escalabilidade.py parquet 3
```

### Resiliência

```powershell
docker compose up -d --scale spark-worker=2
docker compose exec spark-master spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 /opt/rotinas/teste_resiliencia.py
# Durante execução: docker stop <id_worker>
```

## Encerramento

```powershell
cd infraestrutura
docker compose down
```
