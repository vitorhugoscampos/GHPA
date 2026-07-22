<h1 align="center">🌅 Golden Hour Photo AI</h1>

<p align="center">
  <strong>"Vale a pena sair de casa para fotografar o pôr do sol?"</strong><br/>
  Plataforma de dados que calcula um <strong>Sunset Score (0–100)</strong> por local, combinando<br/>
  meteorologia, astronomia, marés, qualidade do ar e cobertura de nuvens.
</p>

<p align="center">
  <img alt="Estado" src="https://img.shields.io/badge/estado-design%20%2F%20blueprint-E8A33D">
  <img alt="Arquitetura" src="https://img.shields.io/badge/arquitetura-Lambda-2C3E60">
  <img alt="Stack" src="https://img.shields.io/badge/Spark%20%C2%B7%20Kafka%20%C2%B7%20Cassandra%20%C2%B7%20Azure-informational-2E8B77">
  <img alt="Docker" src="https://img.shields.io/badge/Docker-Compose-2496ED">
  <img alt="Licença" src="https://img.shields.io/badge/licen%C3%A7a-MIT-lightgrey">
</p>

---

## O que é isto

Projeto de **Data Engineering end-to-end**, desenhado como portefólio profissional. O objetivo prático: dizer a um fotógrafo de paisagem, para cada local monitorizado, **se vale a pena a deslocação para o pôr do sol de hoje** — e a que horas (Golden Hour, Blue Hour), com que maré, nuvens, direção do Sol e Lua, e qual a **probabilidade de céu dramático**.

> Este repositório contém o **desenho completo da solução** (roadmap, arquitetura, ADRs, diagramas) — a fase de Tech Lead **antes** de escrever código.
> 📄 **Roadmap completo:** [`ROADMAP.md`](ROADMAP.md) · [versão PDF](Golden_Hour_Photo_AI_Roadmap.pdf)

## Arquitetura (visão macro)

![Arquitetura completa — Lambda](docs/diagrams/architecture.png)

Arquitetura **Lambda**: uma _Speed Layer_ (Kafka → Spark Structured Streaming → Cassandra → dashboard, de 5 em 5 min) e uma _Batch Layer_ (Spark → Data Lake Medallion → Data Warehouse → Power BI, diária), unidas numa _Serving Layer_ que expõe o Sunset Score.

## O que este projeto demonstra

| Área | Demonstração |
|---|---|
| **Arquitetura Lambda** | Speed + Batch + Serving, com ADR a justificar Lambda vs Kappa |
| **Data Lake Medallion** | Bronze → Silver → Gold (Delta), com contratos e portões entre camadas |
| **Streaming** | Kafka + Spark Structured Streaming (watermark, checkpoint, exactly-once) |
| **Batch & Spark** | RDD, DataFrames e Spark SQL — cada um onde faz sentido |
| **NoSQL** | Cassandra modelado _query-first_ para o dashboard |
| **Data Warehouse** | Star schema dimensional + Power BI |
| **Data Quality** | 6 dimensões, PyDeequ + Great Expectations, gates e quarentena |
| **Cloud & Containers** | Azure (serverless-first) + Docker/Docker Compose desde o dia 1 |
| **Observabilidade & FinOps** | Métricas, logs, traces, alertas e gestão de custos |
| **Engenharia de decisões** | ADRs versionados + matriz de justificações (volume, latência, custo…) |

## Stack

`Python` · `SQL` · `Apache Spark` (RDD/DataFrame/SQL/Structured Streaming) · `Kafka` · `Cassandra` · `Delta Lake` · `ADLS Gen2` · `Azure Synapse` · `Power BI` · `PyDeequ` · `Great Expectations` · `Airflow` / `Azure Data Factory` · `Docker` · `Docker Compose` · `Terraform`/`Bicep` · `Prometheus` · `Grafana` · `Azure`

## Estrutura do repositório

```
golden-hour-photo-ai/
├── ROADMAP.md            # Roadmap técnico completo (25 secções + anexos)
├── docs/
│   ├── adr/              # Architecture Decision Records
│   └── diagrams/         # Diagramas: fonte (.mmd) + render (.png/.svg)
├── ingestion/            # Coletores batch + produtores streaming
├── streaming/ batch/     # Speed Layer / Batch Layer (Spark)
├── shared/scoring/       # Biblioteca partilhada do Sunset Score
├── data_quality/         # Deequ + Great Expectations
├── warehouse/            # Modelo dimensional + Power BI
├── orchestration/        # DAGs (Airflow / ADF)
└── infra/                # Docker, IaC (Terraform/Bicep), monitorização
```

## O Sunset Score, em resumo

Um score **0–100** explicável (rule-based no MVP, ML numa fase futura) que combina os fatores que realmente ditam um bom pôr do sol: nuvens **altas/médias** no ponto ótimo, **aerossóis** (cor do céu), humidade/visibilidade, ausência de obstrução no horizonte, direção do Sol, e maré (nas praias). Acompanha sempre um **fator de confiança** ligado à qualidade dos dados — se faltam dados, o score é humilde, não falsamente preciso. Detalhe em [Anexo C do roadmap](ROADMAP.md#anexo-c--metodologia-do-sunset-score).

## Locais monitorizados (MVP)

🏖️ **Praias:** Esposende · Apúlia · Póvoa de Varzim
⛰️ **Montanhas:** Monte da Franqueira · Santa Luzia (Viana do Castelo)

## Fases

`Fase 0` Fundações → `Fase 1` MVP Batch → `Fase 2` Streaming → `Fase 3` Data Quality & Observabilidade → `Fase 4` Azure & IaC → `Fase 5` Machine Learning. Cada fase entrega algo demonstrável e tem critério de saída próprio ([§21](ROADMAP.md#21-roadmap-por-fases-mvp--produção)).

## Nota de honestidade de engenharia

Com 5 locais, o **volume real é pequeno** (MB/dia). As tecnologias de Big Data aqui são escolhidas para **demonstrar competência** e porque a arquitetura foi desenhada para **escalar por configuração, não por reescrita**. Saber _quando_ uma ferramenta é overkill faz parte do que este projeto quer mostrar — ver [Anexo D](ROADMAP.md#anexo-d--right-sizing--escalabilidade).

## Como correr (planeado)

Todo o ambiente é desenhado para subir com **Docker Compose** (`docker compose up`) — Kafka, Spark, Cassandra, lake, DW e observabilidade incluídos. _A implementação será adicionada a partir da Fase 0._

## Autor

**Vítor Hugo** — Data Engineering · Big Data · Azure
Projeto de portefólio. Feedback e sugestões são bem-vindos.

---

<p align="center"><sub>Documento de design — sem implementação, por desenho. Diagramas em Mermaid (fonte) + PNG (render).</sub></p>
