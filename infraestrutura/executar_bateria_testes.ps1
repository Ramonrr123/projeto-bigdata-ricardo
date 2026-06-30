#Requires -Version 5.1
param(
    [switch]$PularResiliencia
)

$ErroAcao = $ErrorActionPreference
$ErrorActionPreference = "Continue"

$RaizProjeto = Split-Path -Parent $PSScriptRoot
$PastaInfra = Join-Path $RaizProjeto "infraestrutura"
$PastaRelatorios = Join-Path $RaizProjeto "relatorios"
$ArquivoEnv = Join-Path $PastaInfra ".env"
$ArquivoEnvExemplo = Join-Path $PastaInfra ".env.example"
$ComposeFile = Join-Path $PastaInfra "docker-compose.yml"
$PacotesSpark = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
$DataExecucao = Get-Date -Format "yyyy-MM-dd HH:mm:ss"

function Obter-Docker {
    $caminho = Get-Command docker -ErrorAction SilentlyContinue
    if ($caminho) { return $caminho.Source }

    $candidatos = @(
        "$env:ProgramFiles\Docker\Docker\resources\bin\docker.exe",
        "${env:ProgramFiles(x86)}\Docker\Docker\resources\bin\docker.exe"
    )
    foreach ($item in $candidatos) {
        if (Test-Path $item) { return $item }
    }
    return $null
}

function Extrair-MetricasJson {
    param([string]$Saida)
    foreach ($linha in ($Saida -split "`n")) {
        if ($linha -match "^METRICAS_JSON=(.+)$") {
            return $Matches[1] | ConvertFrom-Json
        }
    }
    return $null
}

function Executar-SparkSubmit {
    param(
        [string]$Docker,
        [string]$Script,
        [string[]]$Argumentos = @()
    )

    Write-Host ""
    Write-Host ">> Executando: $Script $($Argumentos -join ' ')" -ForegroundColor Cyan

    $comando = @(
        "compose", "-f", $ComposeFile, "--env-file", $ArquivoEnv,
        "exec", "-T", "spark-master", "spark-submit",
        "--packages", $PacotesSpark,
        "/opt/rotinas/$Script"
    ) + $Argumentos

    $saida = (& $Docker $comando 2>&1 | ForEach-Object { $_.ToString() }) -join "`n"
    Write-Host $saida

    return @{
        Saida = $saida
        Metricas = Extrair-MetricasJson -Saida $saida
    }
}

function Escalar-Workers {
    param([string]$Docker, [int]$Quantidade)

    Write-Host ""
    Write-Host ">> Escalando para $Quantidade worker(s)" -ForegroundColor Cyan
    & $Docker compose -f $ComposeFile --env-file $ArquivoEnv up -d --scale "spark-worker=$Quantidade" | Out-Null
    Start-Sleep -Seconds 15
}

function Salvar-Coleta {
    param(
        [hashtable]$Coleta,
        [string]$StatusGeral,
        [string]$Observacao
    )

    New-Item -ItemType Directory -Force -Path $PastaRelatorios | Out-Null

    $payload = @{
        projeto = "projeto-bigdata-ricardo"
        data_execucao = $DataExecucao
        status_geral = $StatusGeral
        observacao = $Observacao
        topologia = @{
            descricao = "Cada container Docker simula um no independente na rede bigdata. Docker Desktop executa os containers dentro de uma VM Linux (WSL2)."
            nos = @(
                @{ id = "no-1"; container = "spark-master"; papel = "Coordenador Spark" },
                @{ id = "no-2"; container = "spark-worker"; papel = "Executor de processamento" },
                @{ id = "no-3"; container = "minio"; papel = "Armazenamento distribuido (Data Lake)" }
            )
        }
        worker_interrompido = $Coleta.WorkerInterrompido
        ingestao = $Coleta.Ingestao.Metricas
        escalabilidade_1_worker = $Coleta.Escalabilidade1Worker.Metricas
        escalabilidade_2_workers = $Coleta.Escalabilidade2Workers.Metricas
        escalabilidade_3_workers = $Coleta.Escalabilidade3Workers.Metricas
        remocao_no_2_para_1 = $Coleta.RemocaoNo2Para1.Metricas
        resiliencia = $Coleta.Resiliencia.Metricas
    }

    $jsonPath = Join-Path $PastaRelatorios "metricas_bateria_testes.json"
    $payload | ConvertTo-Json -Depth 10 | Set-Content -Path $jsonPath -Encoding UTF8

    $gerador = Join-Path $RaizProjeto "rotinas\gerar_relatorio_metricas.py"
    python $gerador $jsonPath

    Write-Host ""
    Write-Host "Relatorios gerados em: $PastaRelatorios" -ForegroundColor Green
}

$Coleta = @{
    WorkerInterrompido = "nao"
    Ingestao = @{ Metricas = $null }
    Escalabilidade1Worker = @{ Metricas = $null }
    Escalabilidade2Workers = @{ Metricas = $null }
    Escalabilidade3Workers = @{ Metricas = $null }
    RemocaoNo2Para1 = @{ Metricas = $null }
    Resiliencia = @{ Metricas = $null }
}

$Docker = Obter-Docker
if (-not $Docker) {
    $obs = "Docker nao encontrado. Instale o Docker Desktop e execute: .\infraestrutura\executar_bateria_testes.ps1"
    $Coleta.Ingestao.Metricas = @{ status = "nao_executado" }
    $Coleta.Escalabilidade1Worker.Metricas = @{ status = "nao_executado" }
    $Coleta.Escalabilidade2Workers.Metricas = @{ status = "nao_executado" }
    $Coleta.Escalabilidade3Workers.Metricas = @{ status = "nao_executado" }
    $Coleta.RemocaoNo2Para1.Metricas = @{ status = "nao_executado" }
    $Coleta.Resiliencia.Metricas = @{ status = "nao_executado" }
    Salvar-Coleta -Coleta $Coleta -StatusGeral "pendente" -Observacao $obs
    Write-Error $obs
    exit 1
}

Write-Host "Docker encontrado: $Docker" -ForegroundColor Green

if (-not (Test-Path $ArquivoEnv)) {
    Copy-Item $ArquivoEnvExemplo $ArquivoEnv
}

Set-Location $PastaInfra

Write-Host ""
Write-Host ">> Subindo infraestrutura..." -ForegroundColor Cyan
& $Docker compose --env-file $ArquivoEnv up -d --scale spark-worker=1
Start-Sleep -Seconds 30

try {
    $Coleta.Ingestao = Executar-SparkSubmit -Docker $Docker -Script "ingestao_conversao.py"

    Escalar-Workers -Docker $Docker -Quantidade 1
    $Coleta.Escalabilidade1Worker = Executar-SparkSubmit -Docker $Docker -Script "teste_escalabilidade.py" -Argumentos @("parquet", "1")

    Escalar-Workers -Docker $Docker -Quantidade 2
    $Coleta.Escalabilidade2Workers = Executar-SparkSubmit -Docker $Docker -Script "teste_escalabilidade.py" -Argumentos @("parquet", "2")

    Escalar-Workers -Docker $Docker -Quantidade 3
    $Coleta.Escalabilidade3Workers = Executar-SparkSubmit -Docker $Docker -Script "teste_escalabilidade.py" -Argumentos @("parquet", "3")

    Write-Host ""
    Write-Host ">> Teste de remocao de no: 2 workers -> 1 worker" -ForegroundColor Cyan
    Escalar-Workers -Docker $Docker -Quantidade 1
    $Coleta.RemocaoNo2Para1 = Executar-SparkSubmit -Docker $Docker -Script "teste_escalabilidade.py" -Argumentos @("parquet", "1")

    if (-not $PularResiliencia) {
        Write-Host ""
        Write-Host ">> Teste de resiliencia com interrupcao de worker..." -ForegroundColor Cyan
        Escalar-Workers -Docker $Docker -Quantidade 2

        $jobResiliencia = Start-Job -ScriptBlock {
            param($DockerPath, $Compose, $EnvFile, $Pacotes)
            $args = @(
                "compose", "-f", $Compose, "--env-file", $EnvFile,
                "exec", "-T", "spark-master", "spark-submit",
                "--packages", $Pacotes,
                "/opt/rotinas/teste_resiliencia.py"
            )
            & $DockerPath $args 2>&1 | Out-String
        } -ArgumentList $Docker, $ComposeFile, $ArquivoEnv, $PacotesSpark

        Start-Sleep -Seconds 20

        $workerId = (& $Docker ps --filter "name=spark-worker" --format "{{.ID}}" | Select-Object -First 1)
        if ($workerId) {
            Write-Host ">> Interrompendo worker: $workerId" -ForegroundColor Yellow
            & $Docker stop $workerId | Out-Null
            $Coleta.WorkerInterrompido = $workerId
        }

        $saidaResiliencia = Receive-Job -Job $jobResiliencia -Wait
        Remove-Job -Job $jobResiliencia -Force
        Write-Host $saidaResiliencia

        $Coleta.Resiliencia = @{
            Saida = $saidaResiliencia
            Metricas = Extrair-MetricasJson -Saida $saidaResiliencia
        }
    } else {
        $Coleta.Resiliencia.Metricas = @{ status = "pulado" }
    }

    Salvar-Coleta -Coleta $Coleta -StatusGeral "concluido" -Observacao "Bateria executada com sucesso."
    Write-Host ""
    Write-Host "Bateria de testes concluida!" -ForegroundColor Green
}
catch {
    Salvar-Coleta -Coleta $Coleta -StatusGeral "falha_parcial" -Observacao $_.Exception.Message
    throw
}
finally {
    $ErrorActionPreference = $ErroAcao
}
