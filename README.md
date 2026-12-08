# Cotton HVI Lakehouse

Projeto de portfólio de Engenharia de Dados desenvolvido a partir de um cenário real de classificação e controle de qualidade do algodão, utilizando dados de romaneios e resultados de análises HVI.

O objetivo é demonstrar a construção de um pipeline de dados com arquitetura Medallion, processamento com Databricks e PySpark e orquestração com Apache Airflow.

## Objetivo do projeto

Organizar e transformar dados relacionados à classificação de algodão, permitindo consolidar informações de romaneios, fardos e indicadores de qualidade HVI.

O projeto utiliza conhecimentos do processo operacional de classificação e controle de algodão para estruturar uma solução analítica de dados.

## Arquitetura

Foi utilizada a arquitetura Medallion, dividida nas seguintes camadas:

- **Raw:** armazenamento dos arquivos de origem.
- **Bronze:** leitura e ingestão dos dados.
- **Silver:** tratamento, tipagem e organização dos dados.
- **Gold:** criação de tabelas analíticas para consulta e análise.

## Tecnologias utilizadas

- Databricks
- Apache Spark
- PySpark
- Python
- Apache Airflow
- Docker
- PostgreSQL
- Git e GitHub

## Estrutura do pipeline

### Bronze

Leitura dos arquivos de origem e ingestão dos dados para a camada Bronze.

### Silver

Tratamento dos dados, padronização de tipos e preparação das informações para análise.

### Gold

Criação de tabelas analíticas:

- `gold_resumo_romaneios`: resumo dos romaneios e informações de peso e quantidade de fardos.
- `gold_qualidade_hvi`: consolidação dos indicadores de qualidade HVI.
- `gold_distribuicao_cg`: distribuição dos dados por classificação CG.
- `gold_dispersao_hvi`: cálculo do desvio padrão dos indicadores HVI por romaneio.

## Análise de negócio com as tabelas Gold

As tabelas da camada Gold foram desenvolvidas para transformar os dados tratados em informações úteis para análise e acompanhamento da qualidade do algodão.

**Exemplo de pergunta de negócio:**

Como os indicadores de qualidade HVI variam entre os romaneios analisados?

A tabela `gold_dispersao_hvi` permite observar o desvio padrão dos indicadores de qualidade por romaneio, ajudando a identificar diferenças na variabilidade dos resultados entre os grupos analisados.

A tabela `gold_resumo_romaneios` complementa essa análise com informações de quantidade de fardos e peso por romaneio.

Dessa forma, o projeto demonstra como dados operacionais podem ser transformados em informações estruturadas para apoiar análises do negócio.

## Orquestração com Apache Airflow

O projeto utiliza Apache Airflow para orquestrar a execução do Job no Databricks.

A DAG `cotton_hvi_pipeline` realiza a chamada à API do Databricks, acompanha a execução e verifica o resultado do processamento.

O ambiente local foi estruturado com Docker Compose, utilizando:

- Airflow 2.8.1
- PostgreSQL 15
- Webserver
- Scheduler
- LocalExecutor

A comunicação com o Databricks utiliza uma conexão configurada no Airflow, identificada como `databricks_default`.

As credenciais e chaves de segurança são mantidas em variáveis de ambiente no arquivo `.env`, que não deve ser versionado no GitHub. O arquivo `.env.example` apresenta um modelo de configuração sem credenciais reais.

## Evidências do projeto

### Databricks — execução e notebooks

![Job Databricks](docs/evidencias/01_databricks_job_tasks.png)

![Execução Databricks](docs/evidencias/02_databricks_execucao_sucesso.png)

![Lista de notebooks Databricks](docs/evidencias/03_databricks_notebook_lista.jpeg)

### Camadas do pipeline

![Camada Bronze](docs/evidencias/04_databricks_bronze.png)

![Camada Silver](docs/evidencias/05_databricks_silver.png)

![Camada Gold](docs/evidencias/06_databricks_gold.png)

### Resultados analíticos

![Distribuição CG](docs/evidencias/07_resultados_gold_distribuicao_cg.png)

![Qualidade HVI](docs/evidencias/07_resultados_gold_qualidade_hvi.png)

![Resumo dos romaneios](docs/evidencias/07_resultados_gold_resumo_romaneios.png)

![Dispersão HVI - Resultado](docs/evidencias/07_resultados_gold_dispersao1.jpeg)

### Implementação da análise de dispersão

![Dispersão HVI - Código PySpark](docs/evidencias/07_resultados_gold_dispersao2.jpeg)

### Airflow — orquestração

![Execução Airflow](docs/evidencias/08_airflow_execucao_success.png)

![DAGs Airflow](docs/evidencias/09_airflow_dag_lista.png)

## Estrutura do repositório

```text
cotton-hvi-lakehouse/
│
├── README.md
│
├── notebooks/
│   ├── 01_bronze.py
│   ├── 02_silver.py
│   └── 03_gold.py
│
├── airflow/
│   ├── dags/
│   │   └── dag_cotton_hvi_pipeline.py
│   ├── docker-compose.yml
│   ├── .env.example
│   └── .gitignore
│
└── docs/
    └── evidencias/
        ├── 01_databricks_job_tasks.png
        ├── 02_databricks_execucao_sucesso.png
        ├── 03_databricks_notebook_lista.jpeg
        ├── 04_databricks_bronze.png
        ├── 05_databricks_silver.png
        ├── 06_databricks_gold.png
        ├── 07_resultados_gold_distribuicao_cg.png
        ├── 07_resultados_gold_qualidade_hvi.png
        ├── 07_resultados_gold_resumo_romaneios.png
        ├── 07_resultados_gold_dispersao1.jpeg
        ├── 07_resultados_gold_dispersao2.jpeg
        ├── 08_airflow_execucao_success.png
        └── 09_airflow_dag_lista.png
```

## Como executar o ambiente local

1. Instalar o Docker Desktop.
2. Criar o arquivo `.env` na pasta `airflow`, utilizando o `.env.example` como modelo.
3. Preencher as variáveis necessárias com as credenciais e chaves de acesso, sem publicar esses dados no GitHub.
4. Acessar a pasta `airflow`.
5. Executar:

```bash
docker compose up -d
```

6. Acessar o Airflow pelo endereço:

```text
http://localhost:8086
```

7. Configurar a conexão `databricks_default` com o endereço do Workspace e o token de acesso.
8. Disponibilizar a DAG no diretório `airflow/dags`.

A execução do pipeline depende de um Job previamente configurado no Databricks e de uma conexão válida com o Workspace.

## Aprendizados

Durante o desenvolvimento foram trabalhados conceitos de:

- Arquitetura Medallion.
- Ingestão e transformação de dados.
- Processamento distribuído com PySpark.
- Organização de dados para análises.
- Criação de tabelas analíticas.
- Orquestração de pipelines com Apache Airflow.
- Integração entre serviços utilizando Docker.
- Versionamento e documentação com Git e GitHub.

## Sobre o projeto

Este é um projeto de portfólio desenvolvido com finalidade educacional e prática, utilizando um cenário de negócio relacionado à classificação e qualidade do algodão.

O desenvolvimento contou com apoio de ferramentas de inteligência artificial como suporte ao aprendizado, à implementação e à documentação. O objetivo é aprofundar progressivamente o entendimento técnico das ferramentas e das decisões utilizadas no pipeline.
