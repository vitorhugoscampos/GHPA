# Golden Hour Photo AI — Roadmap Técnico

> **"Vale a pena sair de casa para fotografar o pôr do sol?"**
> Plataforma de dados que calcula um **Sunset Score (0–100)** por local, combinando meteorologia, astronomia, marés, qualidade do ar e cobertura de nuvens.

| | |
|---|---|
| **Autor** | Vítor Hugo |
| **Versão do documento** | 1.0 |
| **Estado** | Design / pré-desenvolvimento |
| **Âmbito** | Blueprint de arquitetura e plano de execução (sem implementação) |
| **Locais MVP** | Esposende · Apúlia · Póvoa de Varzim (praia) · Monte da Franqueira · Santa Luzia / Viana do Castelo (montanha) |
| **Perfil demonstrado** | Data Engineering end-to-end: Batch + Streaming, Arquitetura Lambda, Data Lake Medallion, Data Warehouse, Data Quality, Observabilidade, Azure, Docker |

---

## Nota do Tech Lead (ler primeiro)

Este documento foi escrito como se estivesse a desenhar a solução **antes** de escrever a primeira linha de código. Assume três compromissos que atravessam todo o roadmap:

1. **Honestidade de escala.** Com 5 locais e leituras de 5 em 5 minutos, o **volume real é pequeno** (na ordem dos MB/dia, ver §Anexo D). As tecnologias de Big Data aqui usadas — Kafka, Spark, Cassandra — **não são exigidas pelo volume**; são escolhidas para **demonstrar competência** e porque a arquitetura foi desenhada para **escalar para centenas de locais** sem reescrita. Digo isto explicitamente porque um recrutador sénior valoriza mais um candidato que sabe *quando* uma ferramenta é overkill do que um que a usa cegamente.
2. **Right-sizing deliberado.** Onde a arquitetura "de manual" pediria Kubernetes/AKS, o MVP corre em **Docker Compose**. Onde pediria Lambda completa, discuto abertamente a alternativa **Kappa** (§3, ADR-0001). As decisões estão registadas em ADRs para que a *justificação* seja tão visível como a escolha.
3. **Dados como produto.** O entregável final não é um dashboard — é um **Sunset Score fiável, medível e explicável**. Por isso a Data Quality (§15) e a metodologia do score (§Anexo C) recebem tanto peso como os pipelines.

---

## Índice

**Parte I — Visão e Arquitetura**
1. [Visão geral do projeto](#1-visão-geral-do-projeto)
2. [Arquitetura completa](#2-arquitetura-completa)
3. [Arquitetura Lambda](#3-arquitetura-lambda)
4. [Fluxo de dados](#4-fluxo-de-dados)
5. [Arquitetura Azure](#5-arquitetura-azure)
6. [Tecnologias utilizadas](#6-tecnologias-utilizadas)

**Parte II — Repositório e Dados**
7. [Organização do repositório GitHub](#7-organização-do-repositório-github)
8. [Estrutura de pastas](#8-estrutura-de-pastas)
9. [Modelo de dados](#9-modelo-de-dados)
10. [Data Lake](#10-data-lake)
11. [Data Warehouse](#11-data-warehouse)

**Parte III — Pipelines e Operação**
12. [Pipelines](#12-pipelines)
13. [Batch](#13-batch)
14. [Streaming](#14-streaming)
15. [Data Quality](#15-data-quality)
16. [Observabilidade](#16-observabilidade)
17. [Logging](#17-logging)
18. [Monitorização](#18-monitorização)
19. [Segurança](#19-segurança)
20. [Custos](#20-custos)

**Parte IV — Execução e Anexos**
21. [Roadmap por fases (MVP → Produção)](#21-roadmap-por-fases-mvp--produção)
22. [Diagrama de arquitetura](#22-diagrama-de-arquitetura)
23. [Diagrama de fluxo de dados](#23-diagrama-de-fluxo-de-dados)
24. [Lista de APIs](#24-lista-de-apis)
25. [Plano de Machine Learning futuro](#25-plano-de-machine-learning-futuro)

**Anexos**
- [A. Decisões de engenharia & justificações](#anexo-a--decisões-de-engenharia--justificações)
- [B. Architecture Decision Records (ADRs)](#anexo-b--architecture-decision-records-adrs)
- [C. Metodologia do Sunset Score](#anexo-c--metodologia-do-sunset-score)
- [D. Right-sizing & escalabilidade](#anexo-d--right-sizing--escalabilidade)
- [E. Glossário](#anexo-e--glossário)

---

# Parte I — Visão e Arquitetura

## 1. Visão geral do projeto

### 1.1 Problema
O fotógrafo de paisagem investe tempo, deslocação e planeamento para chegar a um local ao fim da tarde. A maioria dos pores-do-sol é banal; os memoráveis dependem de uma combinação subtil de nuvens altas, humidade, aerossóis e ausência de obstáculos no horizonte. Não existe uma ferramenta que responda, de forma quantificada e local, à pergunta prática: **vale a pena ir hoje, a este sítio?**

### 1.2 Solução
Uma plataforma de dados que, para cada um dos locais monitorizados, calcula e apresenta:

- **Sunset Score (0–100)** — probabilidade de um pôr do sol fotograficamente interessante.
- **Golden Hour** e **Blue Hour** — janelas horárias exatas (baseadas na elevação solar).
- **Maré** — altura e fase (relevante para composição em praia e rochas expostas).
- **Neblina / visibilidade**, **cobertura de nuvens por camada** (baixa/média/alta), **direção do Sol** (azimute), **fase e posição da Lua** e **probabilidade de céu dramático**.

O score é produzido em duas velocidades: uma **previsão diária** (batch, para planeamento) e um **ajuste em quase-tempo-real** (streaming de 5 em 5 minutos, para a decisão de "sair agora").

### 1.3 Objetivos do projeto (o que vou demonstrar)
Este é um projeto de **portefólio profissional**. Cada componente existe para provar uma competência de Data Engineering:

| Competência | Como é demonstrada |
|---|---|
| Ingestão de múltiplas fontes | 8–10 APIs heterogéneas, batch e streaming |
| Arquitetura Lambda | Speed + Batch + Serving layers coexistentes |
| Data Lake Medallion | Bronze / Silver / Gold com contratos entre camadas |
| Processamento distribuído | Spark (RDD, DataFrame, Spark SQL), Structured Streaming |
| Mensageria | Kafka (tópicos, partições, chaves, consumidores) |
| NoSQL query-first | Cassandra modelado a partir das consultas |
| Data Warehouse dimensional | Star schema + Power BI |
| Data Quality | 6 dimensões, Deequ, gates e quarentena |
| Observabilidade & FinOps | Métricas, logs, traces, custos |
| Cloud & Containers | Azure + Docker/Docker Compose desde o dia 1 |

### 1.4 Métricas de sucesso (KPIs do sistema, não do céu)
- **Frescura (freshness):** dado de streaming disponível no dashboard em < 2 min após a leitura na fonte.
- **Cobertura:** ≥ 99% dos slots de 5 min com dados para os 5 locais (completude).
- **Fiabilidade do score:** correlação positiva entre Sunset Score previsto e avaliação real das fotos (fase ML; cold-start com validação manual).
- **Disponibilidade:** pipelines batch com sucesso ≥ 99% das execuções; alertas em < 5 min de falha.
- **Custo:** MVP local ≈ €0; MVP em Azure serverless-first < €90/mês (§20).

### 1.5 Fora de âmbito (nesta versão)
Reconhecimento de imagem em webcams, ingestão de EXIF das minhas fotografias e o modelo de ML supervisionado são **fase posterior** (§25). O MVP entrega um score **baseado em regras** (rule-based, §Anexo C), explicável e suficiente para validar toda a plataforma de dados.

---

## 2. Arquitetura completa

### 2.1 Princípios de arquitetura
Toda decisão neste documento serve estes princípios, por ordem de prioridade:

1. **Correção antes de escala.** Primeiro dados certos (DQ, contratos, idempotência); só depois volume.
2. **Paridade dev/prod.** O que corre em Docker Compose localmente mapeia 1:1 para serviços Azure geridos (§5). Sem surpresas no deploy.
3. **Camadas com contratos.** Cada transição (Bronze→Silver→Gold) tem um esquema e um portão de qualidade. Nada avança "sujo".
4. **Serverless-first / scale-to-zero.** Minimizar custo fixo; pagar por uso (§20).
5. **Tudo versionado e decidido por escrito.** Código, infra e *decisões* (ADRs) no mesmo repositório.

### 2.2 Visão macro (as cinco zonas)
A plataforma organiza-se em cinco zonas lógicas. O diagrama completo está em §22.

1. **Zona de Ingestão** — coletores Python que consomem as APIs. Dois modos: *batch* (agendado, diário) e *streaming* (a cada 5 min, publicando em Kafka).
2. **Zona de Processamento (Lambda)** — *Speed Layer* (Spark Structured Streaming) e *Batch Layer* (Spark batch sobre o Data Lake).
3. **Zona de Armazenamento** — Data Lake Medallion (Bronze/Silver/Gold) + Data Warehouse dimensional + Cassandra (vistas de tempo-real).
4. **Zona de Serving** — o Data Warehouse serve o Power BI; o Cassandra serve o dashboard em tempo real; ambos expõem o Sunset Score.
5. **Zona Transversal** — orquestração, Data Quality, observabilidade, logging, segurança e gestão de custos, que atravessam todas as outras.

### 2.3 Componentes e responsabilidades

| Componente | Responsabilidade | Tecnologia (local → Azure) |
|---|---|---|
| Coletores batch | Puxar dados diários das APIs, escrever em Bronze | Python + agendador → Azure Container Apps Jobs / Functions timer |
| Coletores streaming | Ler APIs a cada 5 min, publicar em Kafka | Python (produtores) → ACA / AKS |
| Broker de eventos | Buffer e desacoplamento produtor/consumidor | Kafka → Azure Event Hubs (Kafka API) |
| Speed Layer | Consumir Kafka, agregar janela, calcular score em tempo-real | Spark Structured Streaming → Databricks / Synapse Spark |
| Batch Layer | Transformar Bronze→Silver→Gold, calcular previsão diária | Spark (batch) → Databricks / Synapse Spark |
| Data Lake | Armazenamento em camadas, formatos colunares | MinIO + Delta/Parquet → ADLS Gen2 + Delta |
| NoSQL serving | Vistas de tempo-real de baixa latência | Cassandra → Cosmos DB (Cassandra API) |
| Data Warehouse | Modelo dimensional para BI | PostgreSQL → Azure Synapse / Azure SQL |
| Orquestração | Agendar, encadear e reprocessar pipelines | Apache Airflow → Azure Data Factory / Managed Airflow |
| Data Quality | Validar as 6 dimensões, portões e quarentena | PyDeequ + Great Expectations |
| Visualização batch | Relatórios e histórico | Power BI |
| Dashboard tempo-real | Score ao minuto por local | App leve sobre Cassandra (fora de âmbito de código aqui) |
| Observabilidade | Métricas, logs, traces, alertas | Prometheus + Grafana + Loki → Azure Monitor / App Insights |
| Segredos & IaC | Chaves de API, provisionamento | Docker secrets + `.env` → Key Vault + Terraform/Bicep |

### 2.4 Direito à existência de cada tecnologia
Porque cada peça pesada está aqui — dito sem rodeios (detalhe em §Anexo A e ADRs):

- **Kafka** desacopla a cadência das APIs da cadência do processamento e dá *replay*. Ao volume atual seria dispensável, mas é a fundação para escalar e para demonstrar streaming a sério.
- **Spark** unifica RDD/DataFrame/SQL e o mesmo motor serve batch e streaming — reduz a superfície tecnológica.
- **Cassandra** é a escolha certa para *escrita intensiva* e leituras por chave (local + janela temporal), que é exatamente o padrão do dashboard.
- **Data Lake + DW** coexistem porque servem cargas diferentes: exploração/reprocessamento (lake) vs. agregações modeladas para BI (warehouse).

---

## 3. Arquitetura Lambda

A plataforma implementa uma **Arquitetura Lambda** clássica, com três camadas.

### 3.1 Speed Layer (quase-tempo-real)
```
APIs (5 em 5 min) → Coletores/Produtores → Kafka → Spark Structured Streaming → Cassandra → Dashboard
```
Processa os dados voláteis (temperatura, vento, nuvens, chuva, luminosidade, radar) com **latência baixa** (segundos a minutos). Escreve *vistas incrementais* em Cassandra e um **ajuste em tempo-real** ao Sunset Score. Também persiste o fluxo bruto em Bronze (append), para o batch poder reprocessar.

### 3.2 Batch Layer (verdade histórica)
```
APIs (diário) + Bronze acumulado → Spark (batch) → Silver → Gold → Data Warehouse → Power BI
```
Recalcula, uma ou mais vezes por dia, as **vistas completas e corretas** sobre todo o histórico: previsão do Sunset Score para o pôr do sol de cada dia, tabelas dimensionais e agregações. É aqui que vive a "fonte de verdade".

### 3.3 Serving Layer
Combina as duas anteriores no momento da consulta:
- **Cassandra** serve o *real-time view* (últimos minutos) ao dashboard.
- **Data Warehouse / Gold** serve o *batch view* (previsão do dia, histórico) ao Power BI.
- O dashboard apresenta o **score final** = previsão batch do dia **ajustada** pelo delta de tempo-real (ex.: nuvens a fechar o horizonte nos últimos 30 min).

### 3.4 Porquê Lambda e não Kappa? (resumo — ADR-0001 completo no Anexo B)
Existem duas cadências e dois SLAs genuinamente distintos: um **diário** (planeamento) e um de **5 minutos** (decisão imediata). Além disso quero **reprocessamento histórico** trivial quando a fórmula do score evoluir. Lambda serve isto de forma pedagógica e clara.

**Contudo, sou o primeiro a assinalar o custo:** Lambda implica *lógica duplicada* (score calculado em dois motores). À escala real deste projeto, **Kappa** (um único pipeline de streaming, com reprocessamento por replay do log) seria defensável e mais barato de manter. Mantenho Lambda por **valor demonstrativo** e mitigo a duplicação **isolando a fórmula do score numa biblioteca partilhada**, consumida tanto pelo batch como pelo streaming. A decisão e o seu trade-off estão registados no ADR-0001.

![Arquitetura Lambda — Speed + Batch + Serving](docs/diagrams/lambda.png)

> Fonte editável (diagram-as-code): [`docs/diagrams/lambda.mmd`](docs/diagrams/lambda.mmd)

Diagrama completo da plataforma em §22.

---

## 4. Fluxo de dados

### 4.1 Percurso de um dado, ponto a ponto
Segue-se a viagem de uma leitura desde a fonte até ao ecrã (diagrama em §23):

1. **Origem.** Uma API (ex.: Open-Meteo) devolve JSON para um local e instante.
2. **Ingestão.**
   - *Streaming:* o produtor valida o envelope mínimo e publica em Kafka (`weather.raw`), com **chave = `location_id`** (garante ordem por local e paralelismo por partição).
   - *Batch:* o coletor escreve o payload **tal como recebido** em Bronze, particionado por fonte/data.
3. **Bronze (raw).** Persistência imutável e append-only. Guarda o JSON original + metadados de ingestão (fonte, `ingested_at`, `request_id`). Nunca se apaga; é a rede de segurança para reprocessar.
4. **Portão de qualidade #1** (esquema/validade). Rejeita payloads corrompidos para uma **zona de quarentena**.
5. **Silver (conformado).** Spark limpa, tipifica, normaliza unidades (°C, m/s, hPa), deduplica, resolve fuso horário para UTC + hora local, e *conforma* todas as fontes a um esquema comum por entidade. Delta/Parquet.
6. **Portão de qualidade #2** (completude/consistência/unicidade) antes de promover a Gold.
7. **Gold (curado / negócio).** Modelo dimensional (star schema) + a **feature table do Sunset Score**. É aqui que o score batch é calculado.
8. **Serving.**
   - Gold → carregado no **Data Warehouse** → **Power BI**.
   - Speed Layer → **Cassandra** → **Dashboard**.
9. **Consumo.** O utilizador vê o Sunset Score, golden/blue hour, maré, nuvens, direção do Sol e Lua.

### 4.2 Garantias ao longo do percurso
- **Idempotência:** cada registo carrega uma chave natural (`location_id` + `observed_at` + `source`); reprocessar não duplica.
- **Exactly-once (efetivo):** checkpointing do Spark Structured Streaming + escrita idempotente em Cassandra/Delta.
- **Ordenação:** garantida por partição Kafka (chave = local).
- **Late data:** tratada com *watermark* no streaming (ver §14).
- **Contratos de esquema:** cada camada tem esquema declarado; alterações passam por versionamento (§10.5).

---

## 5. Arquitetura Azure

O projeto é desenhado **cloud-agnostic no core** (Spark, Kafka, Cassandra, Delta são portáveis) mas com um **caminho de deploy nativo em Azure**. A tabela abaixo é o contrato de paridade dev↔cloud.

### 5.1 Mapeamento local (Docker) ↔ Azure

| Capacidade | Local (Docker Compose) | Azure (gerido) | Notas de decisão |
|---|---|---|---|
| Orquestração | Apache Airflow | **Azure Data Factory** ou Managed Airflow | ADF para integração nativa; Airflow se quiser portabilidade |
| Broker de eventos | Apache Kafka | **Event Hubs** (endpoint Kafka) | Compatível com API Kafka; sem gerir brokers |
| Streaming/Batch compute | Spark (contentor) | **Azure Databricks** (job clusters, spot) | Alternativa: Synapse Spark Pools |
| Data Lake | MinIO (S3 API) | **ADLS Gen2** | Hierárquico, seguro, barato |
| Formato de tabela | Delta / Parquet | **Delta Lake** (nativo em Databricks) | ACID no lake |
| NoSQL serving | Cassandra | **Cosmos DB (Cassandra API)** | Serverless; ou Cassandra em AKS para custo |
| Data Warehouse | PostgreSQL | **Synapse (serverless SQL)** ou **Azure SQL** | Serverless paga por TB lido |
| Coletores | Contentores Python | **Container Apps Jobs** / **Functions (timer)** | Scale-to-zero para batch |
| BI | Power BI Desktop | **Power BI Service** | Publicação e refresh agendado |
| Segredos | Docker secrets / `.env` | **Key Vault** | Managed Identity, sem chaves no código |
| Observabilidade | Prometheus + Grafana + Loki | **Azure Monitor** + **Log Analytics** + **App Insights** + Managed Grafana | Correlação nativa |
| IaC | docker-compose.yml | **Bicep** ou **Terraform** | Provisionamento reprodutível |
| Rede | rede bridge Docker | **VNet** + Private Endpoints | Tráfego privado entre serviços |

### 5.2 Topologia Azure recomendada (MVP → Produção)
- **MVP Azure (serverless-first):** ADLS Gen2 + Synapse Serverless + Cosmos DB serverless + Event Hubs Basic + Container Apps + Databricks jobs spot + Power BI + Key Vault + Azure Monitor. Objetivo: **custo quase proporcional ao uso**.
- **Produção:** promover Synapse para pool dedicado se o BI exigir, Cosmos com throughput provisionado autoscale, Databricks com job clusters e pools, tudo dentro de VNet com Private Endpoints e Managed Identities.
- **IaC** obrigatório desde a Fase 4: ambientes `dev` e `prod` a partir do mesmo template (Bicep/Terraform), parametrizados.

Diagrama do mapeamento em §22.4.

---

## 6. Tecnologias utilizadas

### 6.1 Stack por camada

| Camada | Tecnologias |
|---|---|
| Linguagens | **Python 3.11**, **SQL** |
| Ingestão | `requests`/`httpx`, produtores **Kafka** |
| Mensageria | **Apache Kafka** (Event Hubs em Azure) |
| Processamento | **Apache Spark** — **RDD**, **DataFrames**, **Spark SQL**, **Structured Streaming** (PySpark) |
| Armazenamento lake | **Delta Lake** / **Parquet** sobre **ADLS Gen2** (MinIO local) |
| NoSQL | **Apache Cassandra** (Cosmos DB Cassandra API) |
| Data Warehouse | **Azure Synapse** / **Azure SQL** (PostgreSQL local) |
| Data Quality | **PyDeequ** (Amazon Deequ), **Great Expectations** |
| Orquestração | **Apache Airflow** / **Azure Data Factory** |
| BI | **Microsoft Power BI** |
| Contentores | **Docker**, **Docker Compose** |
| IaC | **Terraform** / **Bicep** |
| Observabilidade | **Prometheus**, **Grafana**, **Loki**, **OpenTelemetry**, **Azure Monitor** |
| CI/CD | **GitHub Actions** |
| Testes | **pytest**, **chispa** (asserções sobre DataFrames Spark) |
| ML (futuro) | **scikit-learn** / **LightGBM**, **MLflow**, **Azure ML** |

### 6.2 RDD vs DataFrame vs Spark SQL — quando uso o quê
A pós-graduação cobre os três níveis de API do Spark, por isso o projeto usa cada um **onde faz sentido**, e digo qual é a escolha de produção:

- **DataFrames / Spark SQL — 95% do trabalho.** É a escolha de produção: otimizadas pelo Catalyst/Tungsten, expressivas e legíveis. Toda a transformação Bronze→Silver→Gold e as agregações vivem aqui.
- **RDD — casos pontuais e demonstrativos.** Uso RDD onde há lógica de baixo nível que não mapeia bem para DataFrames (ex.: *parsing* de um payload irregular de webcam, ou uma transformação personalizada linha-a-linha). Documento explicitamente que, quando possível, se prefere DataFrame — mostrar que conheço RDD **e** sei que raramente é a resposta certa é, em si, um sinal de senioridade.

### 6.3 Formatos de dados
- **Bronze:** JSON/CSV comprimido (o payload tal como veio) — prioriza fidelidade, não performance.
- **Silver/Gold:** **Delta Lake** (Parquet + log transacional) — colunar, comprimido, com *schema enforcement*, *time travel* e ACID no lake.

---

# Parte II — Repositório e Dados

## 7. Organização do repositório GitHub

### 7.1 Estratégia de repositório
**Monorepo** único (`golden-hour-photo-ai`). Para um projeto de portefólio, um monorepo conta a história completa num só sítio: ingestão, transformação, infra, DQ, docs e ADRs lado a lado. A navegabilidade para um recrutador é o requisito número um.

### 7.2 Convenções
- **Branching:** *trunk-based* leve — `main` protegida + branches `feat/…`, `fix/…`, `docs/…`. Merge por Pull Request.
- **Commits:** *Conventional Commits* (`feat:`, `fix:`, `docs:`, `refactor:`, `test:`, `chore:`). Permite changelog automático e lê-se como um diário de engenharia.
- **Pull Requests:** template com checklist (testes, DQ, docs, ADR se aplicável). Cada PR arquitetural referencia o ADR que o motiva.
- **CI (GitHub Actions):** lint + testes + validação de esquemas + build das imagens Docker em cada PR.
- **Documentação:** `README.md` como porta de entrada; `docs/` com este roadmap, ADRs e diagramas; diagramas versionados em Mermaid (`.mmd`) **e** renderizados (`.png`).
- **Qualidade de código:** `ruff`/`black` (Python), `pre-commit` hooks, `.editorconfig`.

### 7.3 O que torna este repo "impressionante"
Docs a sério (este ficheiro), ADRs que mostram *raciocínio*, diagramas versionados, `docker compose up` que levanta o ambiente todo, e testes que correm em CI. A mensagem para o recrutador: *este candidato entrega software, não scripts soltos.*

---

## 8. Estrutura de pastas

```
golden-hour-photo-ai/
├── README.md                     # Porta de entrada, pitch, arquitetura, quickstart
├── ROADMAP.md                    # Este documento
├── LICENSE
├── .env.example                  # Variáveis (sem segredos reais)
├── .pre-commit-config.yaml
├── docker-compose.yml            # Levanta todo o ambiente local
├── Makefile                      # Atalhos: make up / make dq / make batch ...
│
├── docs/
│   ├── adr/                      # Architecture Decision Records (0001-…, 0002-…)
│   ├── diagrams/                 # *.mmd (fonte) + *.png (render)
│   └── data-quality/             # Relatórios e catálogo de regras DQ
│
├── ingestion/
│   ├── batch/                    # Coletores diários (um módulo por fonte)
│   └── streaming/                # Produtores Kafka (5 em 5 min)
│
├── streaming/                    # Speed Layer
│   └── spark_streaming/          # Jobs Structured Streaming → Cassandra
│
├── batch/                        # Batch Layer
│   └── spark_jobs/               # Bronze→Silver→Gold, agregações, carga DW
│
├── shared/
│   ├── schemas/                  # Contratos de esquema por camada/entidade
│   └── scoring/                  # Biblioteca partilhada do Sunset Score (batch + streaming)
│
├── data_quality/
│   ├── deequ/                    # Verificações PyDeequ
│   └── great_expectations/       # Suites e checkpoints
│
├── warehouse/
│   ├── models/                   # DDL dimensional (fact/dim), vistas
│   └── powerbi/                  # Ficheiros .pbix / templates
│
├── orchestration/
│   └── airflow/dags/             # DAGs (batch diário, promoção de camadas, DQ)
│
├── infra/
│   ├── docker/                   # Dockerfiles por serviço
│   ├── terraform/  (ou bicep/)   # IaC Azure (dev/prod)
│   └── monitoring/               # Prometheus, Grafana, Loki, alertas
│
├── tests/                        # pytest + chispa (unit, integração, contratos)
└── .github/workflows/            # CI/CD
```

> **Nota:** a pasta `shared/scoring/` é deliberada — é a mitigação da duplicação da Lambda (ADR-0001). A fórmula do score existe **uma vez** e é importada pelo batch e pelo streaming.

---

## 9. Modelo de dados

O modelo segue três níveis: **conceptual** (entidades de negócio), **lógico** (como se organiza por camada) e **físico** (como cada motor as materializa).

### 9.1 Nível conceptual — entidades
- **Location** — local monitorizado (nome, tipo praia/montanha, lat/long, elevação, azimute do horizonte, fuso).
- **WeatherObservation** — leitura instantânea (streaming): temperatura, vento, nuvens por camada, chuva, luminosidade.
- **WeatherForecast** — previsão diária (batch): condições esperadas para a hora do pôr do sol.
- **AstronomyDaily** — nascer/pôr do sol, golden/blue hour, azimute solar, fase e posição da Lua.
- **TideEvent** — preia-mar/baixa-mar, altura, hora (só locais costeiros).
- **AirQuality** — PM2.5/PM10, AOD (aerosol optical depth), poeira — relevante para a cor do céu.
- **CloudObservation** — cobertura por camada (baixa/média/alta), base das nuvens.
- **SunsetScore** — resultado: score 0–100, fatores contribuintes, confiança (ligada à completude dos dados).
- **Webcam** *(futuro)* — imagem para validação visual.
- **PhotoEXIF** *(futuro)* — metadados das minhas fotografias (rótulos para ML).

### 9.2 Nível lógico — por camada Medallion
- **Bronze:** um dataset *por fonte*, esquema livre (JSON), append-only, particionado por `source/ingest_date`.
- **Silver:** um dataset *por entidade conceptual*, esquema forte e conformado (unidades SI, UTC + hora local, deduplicado). Chave natural = `location_id + observed_at + source`.
- **Gold:** modelo **dimensional** para BI + **feature table** para o score.

### 9.3 Nível físico — Data Warehouse (star schema)
**Factos**
- `fact_sunset_score` (grão: local × dia × versão do score) — score, subscores por fator, confiança.
- `fact_weather_obs` (grão: local × timestamp de 5 min) — métricas voláteis (alimentado pelo batch a partir de Bronze/Silver).
- `fact_astronomy_daily` (grão: local × dia).
- `fact_tide_event` (grão: local × evento de maré).

**Dimensões**
- `dim_location` (SCD Tipo 1 — atributos estáveis: nome, tipo, coordenadas, elevação).
- `dim_date` e `dim_time` (calendário e hora do dia).
- `dim_source` (proveniência da API, para linhagem).
- `dim_weather_condition` (categorização: limpo, nublado, neblina, chuva…).

### 9.4 Nível físico — Cassandra (query-first)
Em Cassandra o modelo **nasce das consultas**, não das entidades. As consultas do dashboard são:
- *"Estado atual e últimas leituras de um local"* → tabela particionada por `location_id`, ordenada por `observed_at DESC`.
- *"Score em tempo-real por local para o pôr do sol de hoje"* → tabela por `location_id + sunset_date`.

Modelação: **partição = `location_id`** (distribui a carga e mantém as leituras de um local juntas), **clustering = `observed_at`** (ordena no tempo), **TTL** nas vistas voláteis (ex.: 7 dias) para não crescer indefinidamente.

### 9.5 Feature table do Sunset Score (Gold)
Uma linha por `location_id × sunset_date`, reunindo todos os fatores necessários ao cálculo do score (nuvens por camada na hora dourada, humidade, AOD, visibilidade, prob. de chuva, elevação/azimute solar, obstrução do horizonte, maré). É a fronteira natural entre o Data Engineering e o ML futuro (§25): quando existir modelo, esta tabela é o *feature store*.

Diagrama ER/dimensional (diagram-as-code): [`docs/diagrams/star-schema.mmd`](docs/diagrams/star-schema.mmd).

---

## 10. Data Lake

### 10.1 Arquitetura Medallion
- **Bronze — Raw.** Cópia fiel e imutável do que as APIs devolveram. Fonte de reprocessamento. Formato: JSON/CSV comprimido. Nunca se transforma nem se apaga.
- **Silver — Cleansed/Conformed.** Dados limpos, tipados, deduplicados, unidades e fusos normalizados, conformados a esquema por entidade. Formato: **Delta**.
- **Gold — Curated/Business.** Modelo dimensional + feature table do score, prontos para servir. Formato: **Delta**, otimizado (compactação, Z-order por `location_id`).

![Data Lake Medallion — Bronze/Silver/Gold](docs/diagrams/medallion.png)

> Fonte editável (diagram-as-code): [`docs/diagrams/medallion.mmd`](docs/diagrams/medallion.mmd)

### 10.2 Particionamento
- **Bronze:** `source=/ingest_date=/` (e `hour=` no streaming). Alinhado ao padrão de escrita.
- **Silver/Gold:** `entity=/location_id=/date=`. Alinhado ao padrão de leitura (consultas quase sempre filtram por local e data).

### 10.3 Problema dos ficheiros pequenos
O streaming de 5 min gera **muitos ficheiros minúsculos** — o clássico *small files problem*, que degrada o Spark. Mitigação: escrita em micro-batches com `trigger` adequado, **compactação** periódica (`OPTIMIZE` no Delta) via job batch noturno, e *auto-compaction*. Este é precisamente o tipo de problema real que o projeto demonstra saber resolver.

### 10.4 Retenção e ciclo de vida
- Bronze: retenção longa (histórico é barato em ADLS; *cool/archive tiers* para dados antigos).
- Silver/Gold: retenção alinhada às necessidades de BI/ML; *vacuum* do Delta para limpar versões órfãs.

### 10.5 Evolução de esquema
Contratos de esquema versionados em `shared/schemas/`. Silver/Gold usam *schema enforcement* do Delta; alterações compatíveis via *schema evolution* controlada; alterações *breaking* geram nova versão e ADR.

---

## 11. Data Warehouse

### 11.1 Escolha
- **Local:** PostgreSQL (dimensional, suficiente para desenvolver o modelo e o Power BI).
- **Azure:** **Synapse Serverless SQL** (paga por TB lido — ideal para volume pequeno e intermitente) como default; **Azure SQL** se preferir um motor transacional simples; pool dedicado só se o BI o exigir.

### 11.2 Modelo
Star schema descrito em §9.3. **Grão** declarado por facto (a decisão mais importante de um modelo dimensional). SCD **Tipo 1** em `dim_location` (os atributos de um local raramente mudam e não há valor histórico em versioná-los). Agregações materializadas para os visuais mais pesados do Power BI.

### 11.3 Camada semântica (Power BI)
Modelo estrela importado/DirectQuery, medidas em DAX (score médio, tendência, melhor local do dia), e um *layout* pensado para a pergunta central: **"onde e a que horas vale a pena hoje?"**. Refresh agendado alinhado ao fim do batch diário.

### 11.4 Lake vs Warehouse — porque ambos
O lake serve exploração, reprocessamento e ML (dados semi-estruturados, baratos, flexíveis). O warehouse serve BI (modelado, rápido, governado). Forçar tudo num só seria comprometer um dos dois. Ao volume atual poderia usar só o lake com Synapse Serverless por cima (uma abordagem *lakehouse*) — e digo-o no ADR-0004 — mas manter um DW dimensional explícito demonstra a competência de modelação dimensional, que é o objetivo.

---

# Parte III — Pipelines e Operação

## 12. Pipelines

### 12.1 Orquestração
**Airflow** (local) / **ADF** (Azure) orquestram os pipelines batch. Cada pipeline é um DAG com dependências explícitas. Princípios:

- **Idempotência:** reexecutar um dia não duplica nem corrompe (chaves naturais + escritas *merge/upsert*).
- **Backfill:** DAGs parametrizados por data permitem reprocessar qualquer período histórico (ex.: quando a fórmula do score mudar).
- **Retries com backoff** e **timeouts** por tarefa; **alertas** em falha.
- **SLAs** por DAG (ex.: batch diário concluído antes do pôr do sol local).
- **Sensores** para esperar por dados/ficheiros antes de processar.

### 12.2 DAGs principais (batch)
1. `ingest_daily` — puxa APIs diárias → Bronze.
2. `promote_bronze_to_silver` — limpeza/conformação + DQ gate #1.
3. `promote_silver_to_gold` — dimensional + feature table + DQ gate #2 + cálculo do score batch.
4. `load_warehouse` — carrega Gold no DW.
5. `optimize_lake` — compactação/vacuum do Delta (resolve *small files*).
6. `dq_report` — consolida métricas de qualidade e publica.

![Orquestração batch — DAG Airflow/ADF](docs/diagrams/pipeline-dag.png)

> Fonte editável (diagram-as-code): [`docs/diagrams/pipeline-dag.mmd`](docs/diagrams/pipeline-dag.mmd)

### 12.3 Pipeline de streaming
O job Structured Streaming é um processo contínuo (não um DAG agendado): consome Kafka, mantém estado com *checkpoint*, e escreve em Cassandra + Bronze. O seu ciclo de vida (arranque, checkpoint, recuperação de falha) é gerido como serviço, com monitorização de *lag* (§18).

---

## 13. Batch

### 13.1 Dados recolhidos diariamente
Meteorologia (previsão do dia), humidade, índice UV, dados da Lua (fase, nascer/pôr), hora exata do pôr do sol e **golden/blue hour**, e marés (locais costeiros).

### 13.2 Características
- **Cadência:** 1×/dia (madrugada), com possibilidade de 2ª execução ao início da tarde para refinar a previsão do dia.
- **Janela:** cada execução processa o dia corrente + reconsolida os últimos *N* dias (para acomodar correções tardias das fontes).
- **Incremental vs full:** incremental por omissão (só datas novas/alteradas); full só em backfill.
- **Saídas:** previsão do Sunset Score por local, tabelas dimensionais atualizadas, agregações para Power BI.
- **Portões DQ** entre camadas (§15) — nada é promovido a Gold sem passar.

### 13.3 Volume batch (honesto)
5 locais × algumas dezenas de campos × 1×/dia ≈ **centenas de KB a poucos MB/dia**. O Spark aqui é *demonstrativo e à-prova-de-escala*, não uma necessidade de volume (§Anexo D).

---

## 14. Streaming

### 14.1 Dados recolhidos de 5 em 5 minutos
Temperatura, vento (velocidade/rajada/direção), cobertura de nuvens, chuva/precipitação, luminosidade e radar meteorológico.

### 14.2 Kafka
- **Tópicos** por domínio: `weather.raw`, `clouds.raw`, `radar.raw`.
- **Chave = `location_id`** → ordena por local e distribui por partições.
- **Partições:** poucas no MVP (5 locais); dimensionadas para crescer com o nº de locais.
- **Retenção** do log suficiente para *replay* (ex.: 7 dias) — é isto que dá resiliência e reprocessamento à Speed Layer.

### 14.3 Spark Structured Streaming
- **Micro-batch** (a cadência real das fontes é 5 min; não há vantagem em *continuous processing*).
- **Watermark** para *late data*: aceita atrasos até um limite (ex.: 15 min) e descarta o resto, evitando estado infinito.
- **Estado** para agregações em janela (ex.: tendência de nuvens nos últimos 30 min).
- **Checkpointing** para tolerância a falhas e semântica *exactly-once* efetiva.
- **Sinks:** Cassandra (vista de tempo-real + ajuste ao score) e Bronze (append, para o batch).

### 14.4 Uma honestidade sobre "tempo-real"
Isto é **quase-tempo-real** (near-real-time), não sub-segundo. As APIs atualizam a cada ~5–15 min; prometer menos seria desonesto. O valor está em ter a *pipeline* de streaming correta (Kafka + SS + estado + checkpoint + sink), não em latências artificiais.

---

## 15. Data Quality

A qualidade é tratada como **cidadã de primeira classe**, com verificações automatizadas (**PyDeequ** para métricas/constraints à escala Spark; **Great Expectations** para suites declarativas e documentação) executadas como **portões** entre camadas. Dados que falham vão para **quarentena**, não para produção.

### 15.1 As seis dimensões → verificações concretas

| Dimensão | Pergunta | Exemplos de verificação |
|---|---|---|
| **Accuracy** (Exatidão) | O valor corresponde à realidade? | Intervalos físicos plausíveis (temperatura ∈ [-10, 45] °C; nuvens ∈ [0,100] %); cruzamento entre fontes (OpenWeather vs Open-Meteo dentro de tolerância) |
| **Completeness** (Completude) | Faltam dados? | Sem nulos em campos-chave; existem os 5 locais em cada slot; nº de slots esperados por dia presente |
| **Consistency** (Consistência) | Os dados concordam entre si e no tempo? | Unidades coerentes; `sunset_time` monotónica ao longo do ano; soma de camadas de nuvens coerente com cobertura total |
| **Timeliness** (Atualidade) | Chegou a tempo? | *Freshness*: leitura de streaming com < X min; batch concluído antes do SLA |
| **Validity** (Validade) | Respeita o formato/domínio? | Tipos corretos; `location_id` ∈ conjunto conhecido; timestamps ISO-8601; enums válidos |
| **Uniqueness** (Unicidade) | Há duplicados? | Chave natural (`location_id+observed_at+source`) única; sem eventos repetidos após dedup |

### 15.2 Onde correm os portões
- **Gate #1 (Bronze→Silver):** Validity + Completeness estrutural. Payloads inválidos → quarentena.
- **Gate #2 (Silver→Gold):** Accuracy, Consistency, Uniqueness, Timeliness. Bloqueia promoção se falhar limiar.
- **Score de confiança:** a completude/atualidade dos dados alimenta o **fator de confiança** do Sunset Score — se faltam dados, o score sai com confiança reduzida em vez de um número falsamente preciso.

### 15.3 Governação de DQ
- **Catálogo de regras** versionado (`docs/data-quality/`).
- **Métricas de DQ persistidas** (tendência de qualidade ao longo do tempo) e visíveis em dashboard (§18).
- **Quarentena** inspecionável, com processo de *replay* após correção.

---

## 16. Observabilidade

Observabilidade assenta nos **três pilares** — métricas, logs, traces — mais um quarto específico de dados: **data observability**.

- **Métricas (Prometheus):** throughput por pipeline, *lag* de consumo Kafka, duração de jobs Spark, nº de registos por camada, taxa de erro, custo estimado.
- **Logs (Loki / Log Analytics):** estruturados, centralizados (§17).
- **Traces (OpenTelemetry):** rastreio de uma leitura da ingestão ao serving, para diagnosticar latências.
- **Data observability:** *freshness*, *volume* (deteção de quedas anómalas de registos), *schema drift*, e *distribuição* (deteção de desvios estatísticos nos valores) — os sinais que dizem que "os dados estão a mentir" antes de o utilizador reparar.

Visualização em **Grafana** (local) / **Managed Grafana + Azure Monitor** (cloud).

---

## 17. Logging

- **Estruturado (JSON):** cada log é uma linha JSON com `timestamp`, `level`, `service`, `pipeline`, `location_id`, `request_id`/`correlation_id`, `message`.
- **Correlation ID:** propagado da ingestão ao serving, permitindo reconstruir o percurso de um dado (liga-se aos traces).
- **Níveis:** `DEBUG` (dev) → `INFO` (fluxo normal) → `WARNING` (degradação, ex.: fonte em fallback) → `ERROR` (falha recuperável) → `CRITICAL` (paragem).
- **Centralização:** Loki (local) / Log Analytics (Azure), com retenção e pesquisa.
- **Boas práticas:** nunca registar segredos ou chaves de API; amostragem em caminhos de alto volume.

---

## 18. Monitorização

### 18.1 Dashboards operacionais
- **Saúde dos pipelines:** sucesso/falha, duração, tendência.
- **Lag de streaming:** atraso do consumidor Kafka vs. produção — o sinal precoce de problemas.
- **Frescura de dados:** minutos desde a última leitura por local/fonte.
- **Qualidade:** score DQ por dimensão e por dataset ao longo do tempo.
- **Custo:** gasto Azure estimado vs. orçamento (§20).

### 18.2 Alertas
- Regras no Alertmanager (local) / Azure Monitor Alerts (cloud): falha de DAG, *lag* acima do limiar, frescura degradada, portão DQ reprovado, custo a exceder orçamento.
- **Encaminhamento** para e-mail (MVP); extensível a Slack/Teams.
- **Filosofia:** poucos alertas, acionáveis. Alerta que não exige ação é ruído — e ruído mata a monitorização.

---

## 19. Segurança

Mesmo com dados maioritariamente públicos, a segurança é desenhada desde o início — é isso que distingue um projeto profissional.

- **Segredos:** chaves de API **nunca** no código nem no Git. Local: Docker secrets / `.env` (com `.env.example` versionado, sem valores). Azure: **Key Vault** + **Managed Identities** (sem chaves em lado nenhum).
- **Menor privilégio:** RBAC por serviço; identidades geridas com acesso mínimo (ex.: o coletor escreve só em Bronze).
- **Rede:** em Azure, **VNet** + **Private Endpoints** — o tráfego entre lake, DW, Cosmos e compute não sai para a internet pública.
- **Cifra:** em repouso (ADLS/Cosmos/SQL cifrados por omissão) e em trânsito (TLS).
- **Classificação de dados:** os dados meteorológicos são públicos e de baixa sensibilidade. **Exceção importante (fase futura):** os **EXIF das minhas fotografias contêm geolocalização e datas** — isso é **PII/dados pessoais**. Quando entrarem (§25), passam a exigir tratamento adequado (anonimização de coordenadas sensíveis, consentimento próprio, retenção definida).
- **Cadeia de fornecimento:** *scanning* de dependências e de imagens Docker em CI; *pinning* de versões.
- **Gestão de rate limits & termos:** respeitar limites e licenças de cada API (§24) — uma questão de segurança operacional e de conformidade.

---

## 20. Custos

Filosofia **FinOps**: o custo é um requisito de arquitetura, não uma surpresa no fim do mês. Estratégia **serverless-first / scale-to-zero**.

### 20.1 Estimativa indicativa (a validar no Azure Pricing Calculator)

| Cenário | Descrição | Custo estimado |
|---|---|---|
| **Local (Docker Compose)** | Todo o stack no meu computador; APIs em free tier | **≈ €0/mês** |
| **Azure MVP (serverless-first)** | ADLS + Synapse Serverless + Cosmos serverless + Event Hubs Basic + Container Apps (scale-to-zero) + Databricks jobs spot + Power BI Free/Pro + Key Vault + Monitor | **≈ €40–90/mês** |
| **Azure Produção** | Throughput provisionado, VNet/Private Endpoints, pools dedicados conforme necessidade | **variável, €150+/mês** |

> Valores **indicativos** para dimensionamento — os preços Azure variam por região e ao longo do tempo e devem ser confirmados no [Azure Pricing Calculator](https://azure.microsoft.com/pricing/calculator/) antes de qualquer compromisso.

### 20.2 Alavancas de otimização
- **Serverless e scale-to-zero** nos coletores (Container Apps Jobs) e no DW (Synapse Serverless).
- **Spot / low-priority** nos job clusters de Spark.
- **Free tiers** das APIs (dimensionar a cadência para caber nos limites gratuitos).
- **Tiering de armazenamento** (hot/cool/archive) no Bronze histórico.
- **Compactação** (reduz nº de ficheiros e custo de leitura).
- **Orçamento + alertas de custo** no Azure (para não haver surpresas).

### 20.3 O maior otimizador de custo é o right-sizing
Correr o MVP inteiro **localmente em Docker** durante o desenvolvimento mantém o custo em ≈ €0. A migração para Azure (Fase 4) é deliberada e faseada, só quando há valor demonstrável em mostrá-la no portefólio.

---

# Parte IV — Execução e Anexos

## 21. Roadmap por fases (MVP → Produção)

Faseamento incremental — **cada fase entrega algo funcional e demonstrável**, e nenhuma depende de a seguinte existir.

### Fase 0 — Fundações *(base)*
Repositório, `docker-compose.yml` esqueleto, convenções (commits, PR, CI), primeiros ADRs, este roadmap, diagramas. **Saída:** `docker compose up` levanta os serviços vazios; CI verde.

### Fase 1 — MVP Batch *(o coração)*
Coletores diários → Bronze → Silver → Gold → Data Warehouse → **Power BI**, para os 5 locais. **Sunset Score v1 (rule-based)**. Portões DQ básicos. **Saída:** relatório diário no Power BI que já responde à pergunta central. *Se só existisse esta fase, o projeto já teria valor.*

### Fase 2 — Streaming *(a Speed Layer)*
Kafka + Spark Structured Streaming + Cassandra + dashboard de tempo-real. Ajuste em tempo-real do score. **Saída:** score que reage às condições dos últimos minutos.

### Fase 3 — Qualidade & Observabilidade *(o polimento profissional)*
DQ completa (6 dimensões, Deequ + GE, quarentena), Prometheus/Grafana/Loki, alertas, data observability. **Saída:** a plataforma torna-se *operável e fiável*, não só funcional.

### Fase 4 — Azure & IaC *(a cloud)*
Migração faseada para Azure via Terraform/Bicep; ambientes dev/prod; Key Vault, Private Endpoints, Azure Monitor. **Saída:** o mesmo sistema a correr *cloud-native*, provisionado por código.

### Fase 5 — Machine Learning & Enriquecimento *(o futuro)*
EXIF das minhas fotos + webcams (visão computacional) como rótulos; modelo supervisionado do Sunset Score; MLflow + Azure ML. **Saída:** score aprendido com dados reais, a superar o rule-based (§25).

| Fase | Foco | Critério de saída (Definition of Done) |
|---|---|---|
| 0 | Fundações | Ambiente sobe; CI verde; ADRs iniciais |
| 1 | MVP Batch | Power BI com score diário para 5 locais |
| 2 | Streaming | Dashboard tempo-real com ajuste ao score |
| 3 | DQ + Obs. | Portões DQ + dashboards + alertas ativos |
| 4 | Azure/IaC | Deploy reprodutível dev/prod por IaC |
| 5 | ML | Modelo a superar o baseline rule-based |

> **Nota sobre prazos:** deliberadamente não fixo semanas — é um projeto pessoal com ritmo variável. Uso *critérios de saída* em vez de datas, que é como se gere âmbito quando o tempo é incerto.

---

## 22. Diagrama de arquitetura

Diagrama de alto nível da Arquitetura Lambda completa. Fonte Mermaid em `docs/diagrams/architecture.mmd`; render em `docs/diagrams/architecture.png`.

![Arquitetura completa — Lambda](docs/diagrams/architecture.png)

> Fonte editável (diagram-as-code): [`docs/diagrams/architecture.mmd`](docs/diagrams/architecture.mmd)

### 22.4 Mapeamento Azure (diagrama)
Fonte em `docs/diagrams/azure.mmd`; render em `docs/diagrams/azure.png`.

![Arquitetura em Microsoft Azure](docs/diagrams/azure.png)

> Fonte editável (diagram-as-code): [`docs/diagrams/azure.mmd`](docs/diagrams/azure.mmd)

---

## 23. Diagrama de fluxo de dados

Percurso de uma leitura da fonte ao ecrã, com portões de qualidade. Fonte em `docs/diagrams/data-flow.mmd`; render em `docs/diagrams/data-flow.png`.

![Fluxo de dados — da fonte ao ecrã](docs/diagrams/data-flow.png)

> Fonte editável (diagram-as-code): [`docs/diagrams/data-flow.mmd`](docs/diagrams/data-flow.mmd)

---

## 24. Lista de APIs

Fontes de dados, o seu papel, cadência e notas operacionais. **Avaliação honesta incluída** — nem todas as fontes pedidas têm o mesmo valor para um Sunset Score, e digo qual é qual.

| API | Dados fornecidos | Modo | Auth / Custo | Valor p/ o score | Notas |
|---|---|---|---|---|---|
| **Open-Meteo** | Previsão, nuvens por camada (baixa/média/alta), humidade, UV, visibilidade | Batch + Stream | Sem chave / gratuito | **Alto** | Excelente base gratuita; nuvens por camada são o fator #1 |
| **OpenWeather** | Tempo atual/previsão, nuvens, poluição do ar | Batch + Stream | Chave / free tier | **Alto** | Fonte de *cross-check* (accuracy) e Air Pollution API |
| **Sunrise-Sunset API** | Nascer/pôr do sol, crepúsculos (civil/náutico/astronómico) | Batch | Sem chave / gratuito | **Alto** | Base de Golden/Blue Hour |
| **IPMA** *(local PT)* | Meteo, UV, estado do mar, avisos (Portugal) | Batch | Sem chave / gratuito | **Alto** | Fonte oficial nacional — mais-valia de domínio local |
| **Air Quality (Open-Meteo)** | PM2.5/PM10, **AOD**, poeira | Batch + Stream | Sem chave / gratuito | **Médio-Alto** | Aerossóis explicam a *cor* do céu — preditor real de "drama" |
| **Tides (WorldTides/Stormglass/IH)** | Preia/baixa-mar, altura | Batch | Chave / free tier limitado | **Médio** (só praias) | Instituto Hidrográfico como referência nacional |
| **Windy** | Point Forecast + camadas de radar | Batch + Stream | Chave / limitado | **Médio** | Bom para radar/vento; termos de uso a respeitar |
| **NASA APIs** | AOD/aerossóis (MODIS), imagem (EPIC), eventos (EONET) | Batch | Chave (DEMO) / gratuito | **Médio-Baixo** (enriquecimento) | AOD é útil; restante é *nice-to-have* |
| **OpenStreetMap / Overpass** | Metadados de local, elevação, obstáculos no horizonte | Setup | Sem chave / gratuito | **Médio** (uma vez) | Usado sobretudo na configuração dos locais |
| **Webcams (Windy Webcams)** | Imagens ao vivo | Stream | Chave / limitado | **Futuro** | Validação visual + rótulos para ML |
| **EXIF (fotos próprias)** | Metadados das minhas fotografias | Batch | Local / — | **Futuro** | Rótulos supervisionados para o modelo (§25) — **contém PII** |

> **Decisão de fontes:** o MVP assenta em **Open-Meteo + Sunrise-Sunset + IPMA + Air Quality** (todas gratuitas e sem fricção de chave), com **OpenWeather** para *cross-check*. Windy/NASA/Tides entram como enriquecimento; Webcams/EXIF ficam para a fase de ML.

---

## 25. Plano de Machine Learning futuro

O ML é **fase posterior** e deliberadamente desenhado para assentar na plataforma de dados já construída — a `feature table` da Gold (§9.5) é, desde o início, o futuro *feature store*.

### 25.1 Formulação do problema
- **Baseline (MVP):** Sunset Score **rule-based** (§Anexo C) — explicável, sem necessidade de dados rotulados. Resolve o *cold-start*.
- **Modelo v2:** **regressão** — prever uma pontuação de qualidade do pôr do sol; ou **classificação** binária *"vale a pena / não vale"*. Começo pela regressão sobre uma nota de qualidade.

### 25.2 Rótulos (labels) — o desafio central
Um score precisa de "verdade" para aprender. Fontes de rótulo:
1. **EXIF + avaliação das minhas fotos:** cada saída fotográfica torna-se um exemplo rotulado (data/hora/local + a minha nota de qualidade).
2. **Análise de webcams (visão computacional):** medir "drama" do céu (cor, contraste, estrutura de nuvens) em imagens ao pôr do sol, gerando rótulos fracos (*weak labels*) em escala.
3. **Validação manual** no arranque, para calibrar.

### 25.3 Features
Todas já produzidas pela pipeline: nuvens por camada na golden hour, humidade, **AOD/aerossóis**, visibilidade, prob. de chuva, elevação/azimute solar, obstrução do horizonte (OSM), maré, estação do ano. *Feature engineering* adicional: interações (ex.: nuvens altas × aerossóis), tendências temporais (nuvens a abrir/fechar).

### 25.4 Ciclo de vida do modelo (MLOps)
- **Treino:** começar simples — `scikit-learn` / **LightGBM** (tabular, interpretável) antes de qualquer deep learning.
- **Tracking:** **MLflow** (experiências, métricas, artefactos) → **Azure ML** na cloud.
- **Registo & versionamento** de modelos; *scoring* em batch integrado no DAG Gold.
- **Monitorização de modelo:** *drift* de dados e de conceito, degradação de performance — reaproveitando a observabilidade já existente (§16).
- **Reprodutibilidade:** dados versionados (Delta *time travel*) + código + parâmetros.

### 25.5 Ética e limites
Prever a beleza de um pôr do sol é intrinsecamente incerto e subjetivo. O sistema comunica **confiança**, não certezas, e o rule-based permanece como *fallback* explicável. Os dados EXIF são pessoais (§19) e tratados como tal.

---

# Anexos

## Anexo A — Decisões de engenharia & justificações

Tabela-resumo das nove dimensões de decisão exigidas, com a posição tomada e a sua razão. Cada linha corresponde, quando aplicável, a um ADR (Anexo B).

| Dimensão | Decisão | Justificação |
|---|---|---|
| **Volume** | Desenhar para pequeno agora, escalar por design | 5 locais × 5 min ≈ MB/dia (§Anexo D). Tooling de Big Data é demonstrativo e à-prova-de-escala, não uma necessidade — e digo-o abertamente |
| **Latência** | Dois SLAs: diário (batch) + ~5 min (streaming) | As duas cadências são reais e distintas; justifica a Lambda (ADR-0001). Near-real-time honesto, não sub-segundo |
| **Padrão arquitetural** | Lambda (com Kappa avaliado e recusado) | Dois SLAs + reprocessamento histórico + valor pedagógico; duplicação mitigada por lib de score partilhada (ADR-0001) |
| **Storage** | Data Lake Medallion (Delta) + DW dimensional + Cassandra | Cargas distintas: exploração/ML (lake), BI (DW), tempo-real por chave (Cassandra). Formatos: raw em Bronze, Delta em Silver/Gold (ADR-0004) |
| **Compute** | Spark unificado (batch + streaming) | Um motor, três APIs (RDD/DF/SQL); reduz superfície tecnológica e reaproveita código |
| **Cluster** | Sem cluster no MVP (Docker Compose); Databricks/AKS só à escala | Kubernetes seria overkill para 5 locais; right-sizing deliberado (ADR-0003) |
| **Deployment** | Docker/Compose desde o dia 1 → IaC (Terraform/Bicep) para Azure | Paridade dev/prod; provisionamento reprodutível; migração faseada (Fase 4) |
| **Custos** | Serverless-first / scale-to-zero; local ≈ €0 | FinOps como requisito; alavancas em §20; orçamento com alertas |
| **Operações** | Observabilidade + DQ + alertas acionáveis desde a Fase 3 | Sistema operável, não só funcional; poucos alertas, todos acionáveis |

---

## Anexo B — Architecture Decision Records (ADRs)

Os ADRs vivem em `docs/adr/` e registam *porquê*, não só *o quê*. Formato: Contexto · Decisão · Alternativas · Consequências. Abaixo, o índice e três exemplos completos.

### Índice de ADRs
| # | Título | Estado |
|---|---|---|
| 0001 | Arquitetura Lambda vs Kappa | Aceite |
| 0002 | Cassandra vs. alternativas para serving de tempo-real | Aceite |
| 0003 | Docker Compose no MVP; sem Kubernetes | Aceite |
| 0004 | Delta Lake como formato de tabela Silver/Gold | Aceite |
| 0005 | Airflow vs. Azure Data Factory para orquestração | Proposto |
| 0006 | PyDeequ + Great Expectations para Data Quality | Aceite |
| 0007 | Synapse Serverless vs. pool dedicado para o DW | Proposto |

### ADR-0001 — Arquitetura Lambda vs Kappa
**Estado:** Aceite

**Contexto.** Existem dois requisitos de latência: uma previsão **diária** (planeamento) e um ajuste de **5 em 5 minutos** (decisão imediata). Além disso, a fórmula do Sunset Score vai evoluir, exigindo **reprocessamento histórico** frequente.

**Decisão.** Adotar **Arquitetura Lambda** (Speed + Batch + Serving).

**Alternativas consideradas.**
- *Kappa* (só streaming, reprocessamento por replay): menos código duplicado, um só paradigma. **Recusada** por reduzir o valor demonstrativo (o projeto quer mostrar batch *e* streaming) e por o replay de todo o histórico ser menos direto para reprocessamentos analíticos pesados.
- *Só batch:* falha o requisito de tempo-real.

**Consequências.**
- (+) Demonstra domínio de ambos os paradigmas; reprocessamento histórico trivial; SLAs separados e claros.
- (−) **Lógica duplicada** (score em dois motores). **Mitigação:** isolar a fórmula do score numa **biblioteca partilhada** (`shared/scoring/`) importada por batch e streaming.
- (−) Mais componentes para operar — aceitável dado o objetivo pedagógico.

> Nota de honestidade sénior: à escala real (5 locais), Kappa seria defensável e mais barato de manter. A escolha de Lambda é *deliberadamente pedagógica* e está aqui registada como tal.

### ADR-0003 — Docker Compose no MVP; sem Kubernetes
**Estado:** Aceite

**Contexto.** A arquitetura tem muitos serviços (Kafka, Spark, Cassandra, Airflow, lake, DW, observabilidade). A tentação "de manual" é orquestrar com Kubernetes.

**Decisão.** MVP corre em **Docker Compose**. Kubernetes/AKS só entra (se entrar) na fase de escala.

**Alternativas.** *Kubernetes local (kind/minikube)*: recusado — complexidade operacional desproporcional a 5 locais e a um projeto de um só programador.

**Consequências.** (+) Ambiente sobe com um comando; foco no data engineering, não no cluster ops. (−) Não demonstra K8s — aceitável; demonstro Docker/Compose e IaC, e menciono o caminho AKS para escala.

### ADR-0004 — Delta Lake como formato de tabela Silver/Gold
**Estado:** Aceite

**Contexto.** As camadas Silver/Gold precisam de leituras rápidas, *schema enforcement*, e capacidade de correção/reprocessamento.

**Decisão.** **Delta Lake** (Parquet + log transacional) em Silver/Gold; JSON/CSV bruto em Bronze.

**Alternativas.** *Parquet puro*: sem ACID nem *time travel*. *Iceberg/Hudi*: válidos, mas Delta integra-se nativamente com Databricks (caminho Azure) e é o mais direto de demonstrar.

**Consequências.** (+) ACID no lake, *time travel* (reprodutibilidade de ML), *schema evolution* controlada, `OPTIMIZE` para *small files*. (−) Ligeiro overhead de gestão do log — negligenciável.

*(ADRs 0002, 0005–0007 seguem o mesmo formato no repositório.)*

---

## Anexo C — Metodologia do Sunset Score

O score **rule-based** do MVP é transparente e explicável — cada ponto tem uma razão. É a base sobre a qual o ML (§25) irá depois melhorar.

### C.1 Fatores e intuição
| Fator | Fonte | Intuição fotográfica |
|---|---|---|
| Nuvens **altas/médias** | Open-Meteo | O ingrediente #1: nuvens altas (cirros) apanham a luz e "incendeiam"; ponto ótimo ≈ 30–70% |
| Nuvens **baixas** | Open-Meteo | Penalizam: tapam o sol no horizonte |
| **Aerossóis / AOD** | Air Quality / NASA | Aerossóis moderados intensificam a cor; excesso = *washout* |
| **Humidade / visibilidade** | Open-Meteo / IPMA | Neblina ligeira pode dramatizar; nevoeiro cerrado bloqueia |
| **Prob. de chuva** | Open-Meteo | Aguaceiros com abertura = drama; chuva contínua = penaliza |
| **Obstrução do horizonte** | OSM / elevação | Sol tem de "chegar" ao horizonte visível do local |
| **Azimute solar vs. enquadramento** | Astronomia | O sol põe-se no enquadramento certo para aquele local? |
| **Maré** (praias) | Tides / IH | Baixa-mar expõe poças/rochas — valor de composição |
| **Vento** | Open-Meteo | Conforto + movimento (ondas/nuvens) |

### C.2 Cálculo (conceptual, sem código)
1. Cada fator é normalizado para [0, 1] por uma função de resposta (ex.: curva em sino para o ponto ótimo das nuvens altas).
2. Combinação por **soma ponderada** (pesos afinados manualmente no MVP; aprendidos no ML).
3. Resultado escalado para **0–100**.
4. Um **fator de confiança** (derivado da completude/atualidade dos dados — liga-se à DQ, §15) acompanha o score: dados em falta → confiança menor, não um número falsamente preciso.

### C.3 Speed vs Batch
O **batch** calcula a previsão do score para o pôr do sol de cada dia. O **streaming** aplica um **delta em tempo-real** (ex.: nuvens baixas a fechar o horizonte nos últimos 30 min) para ajustar o score na hora da decisão.

---

## Anexo D — Right-sizing & escalabilidade

### D.1 O volume real (as contas)
- **Streaming:** 5 locais × 1 leitura / 5 min = 1 440 leituras/local/dia = **7 200 registos/dia**. Mesmo com 10 métricas cada e várias fontes, fica em **poucos MB/dia**.
- **Batch:** dezenas de campos × 5 locais × 1×/dia = **centenas de KB/dia**.
- **Um ano de histórico:** ordem dos **GB**, não TB.

**Conclusão:** isto é *small data*. Um único script Python com um Postgres resolveria o problema funcional. **E não faz mal admiti-lo** — o objetivo é demonstrar a arquitetura que *escalaria*, não fingir um volume que não existe.

### D.2 O que muda ao escalar
A arquitetura foi desenhada para que crescer signifique **configurar, não reescrever**:

| Escala | O que muda |
|---|---|
| **5 locais** (MVP) | Docker Compose; poucas partições Kafka; clusters mínimos |
| **~50 locais** | Mais partições Kafka; job clusters Spark ligeiramente maiores; Cosmos com autoscale |
| **~500 locais** | AKS para os coletores; Databricks com pools; particionamento do lake revisto |
| **~5 000+ locais** | Kafka dimensionado, Spark em cluster dedicado, DW em pool dedicado, particionamento geográfico |

O facto de o salto de escala ser sobretudo **configuração** é, ele próprio, a prova de que a arquitetura está bem desenhada.

---

## Anexo E — Glossário

| Termo | Significado |
|---|---|
| **Golden Hour** | Período após o nascer / antes do pôr do sol (sol baixo) com luz quente e suave |
| **Blue Hour** | Crepúsculo (sol abaixo do horizonte) com dominante azul |
| **Sunset Score** | Métrica 0–100 desta plataforma para a qualidade prevista do pôr do sol |
| **Lambda (arquitetura)** | Padrão com camadas Speed (tempo-real) + Batch (histórico) + Serving |
| **Kappa (arquitetura)** | Alternativa só-streaming, com reprocessamento por *replay* do log |
| **Medallion** | Organização do lake em Bronze (raw) / Silver (limpo) / Gold (curado) |
| **AOD** | *Aerosol Optical Depth* — medida de aerossóis, preditor da cor do céu |
| **SCD** | *Slowly Changing Dimension* — estratégia de histórico numa dimensão |
| **Watermark** | Limite temporal que define até quando se aceitam dados atrasados |
| **Idempotência** | Propriedade de reexecutar sem duplicar/corromper resultados |
| **ADR** | *Architecture Decision Record* — registo escrito de uma decisão e do seu porquê |
| **DQ** | *Data Quality* — qualidade de dados e as suas seis dimensões |
| **IaC** | *Infrastructure as Code* — provisionar infra por código (Terraform/Bicep) |
| **FinOps** | Gestão de custo de cloud como disciplina de engenharia |

---

*Documento de design — Golden Hour Photo AI · v1.0 · sem implementação, por desenho.*
