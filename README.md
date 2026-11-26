# Cotton HVI Lakehouse

Projeto de estudo de Engenharia de Dados com foco no processamento e na organização de dados de classificação de algodão, utilizando informações extraídas de laudos HVI em PDF.

O objetivo é transformar dados inicialmente disponibilizados em arquivos PDF em tabelas estruturadas, organizadas em uma arquitetura de dados baseada no conceito **Medallion Architecture (Bronze, Silver e Gold)**.

O projeto também utiliza o Apache Airflow para orquestrar a execução de um Job no Databricks.

## Objetivo do projeto

Simular um fluxo de Engenharia de Dados aplicado ao contexto operacional do algodão, desde a leitura dos laudos até a geração de tabelas analíticas que permitam acompanhar características físicas e comerciais dos lotes.

O projeto utiliza conhecimentos do domínio de classificação de algodão e indicadores HVI, combinados com ferramentas de processamento e organização de dados.

## Arquitetura

O pipeline está organizado em três camadas:

### Bronze
- Leitura e extração de informações dos laudos HVI em PDF.
- Organização dos registros extraídos em uma tabela estruturada.
- Preservação dos dados de origem para rastreabilidade.

### Silver
- Tipagem e padronização dos campos.
- Preparação dos dados para análises posteriores.
- Organização dos registros para consumo pela camada Gold.

### Gold
Geração de tabelas analíticas com indicadores de interesse operacional e comercial:

- `gold_resumo_romaneios`: resumo dos romaneios, quantidade de fardos e informações de peso.
- `gold_qualidade_hvi`: indicadores estatísticos de qualidade HVI.
- `gold_distribuicao_cg`: distribuição dos fardos por classificação CG.
- `gold_dispersao_hvi`: informações para análise da dispersão dos indicadores HVI.

## Orquestração

A execução das etapas é organizada por um Job no Databricks, chamado `job_algodao_pipeline_v2`.

O Job possui três tarefas encadeadas:

1. `bronze_leitura_pdfs`
2. `silver_tipagem`
3. `gold_agregacoes`

O Apache Airflow é utilizado para iniciar o Job por meio da API REST do Databricks e acompanhar sua execução até a conclusão.

A DAG utilizada é:

`cotton_hvi_pipeline`

A integração utiliza uma conexão do Airflow para armazenar as credenciais de acesso, evitando deixar o token diretamente no código-fonte.

## Tecnologias utilizadas

- Python
- PySpark
- Apache Spark
- Databricks
- Apache Airflow 2.8.1
- Docker Compose
- API REST do Databricks
- Git e GitHub

## Estrutura do projeto

```text
cotton-hvi-lakehouse/
│
├── airflow/
│   ├── dags/
│   │   └── dag_cotton_hvi_pipeline.py
│   ├── docker-compose.yaml
│   ├── logs/
│   └── plugins/
│
├── notebooks/
│   ├── 01_bronze_leitura_pdfs_EXPLORATORIO
│   ├── 02_silver_tipagem
│   └── 03_gold_agregacoes
│
├── docs/
│   └── evidencias/
│
├── README.md
└── .gitignore
```

## Resultados

O pipeline foi executado com as três etapas organizadas no Databricks Job e acionadas por meio de uma DAG do Airflow.

Na amostra processada, foram organizados dados de 8 romaneios, totalizando 1.120 registros de fardos.

As tabelas Gold permitem consultar informações resumidas por romaneio, indicadores de qualidade HVI, distribuição CG e dispersão dos indicadores.

## Evidências do projeto

As evidências visuais da execução e dos resultados serão organizadas na pasta `docs/evidencias/`.

- Configuração do Job no Databricks.
- Execução das tarefas Bronze, Silver e Gold.
- Estrutura e execução da DAG no Airflow.
- Resultados das tabelas analíticas da camada Gold.

## Próximas melhorias

- Implementar testes automatizados de qualidade dos dados.
- Documentar melhor os indicadores HVI e a classificação CG.
- Desenvolver um dashboard para visualização dos resultados.
- Melhorar o tratamento de falhas e o monitoramento da orquestração.
- Ampliar a quantidade de dados processados.

## Observação

Este é um projeto de estudo e desenvolvimento de portfólio, construído a partir de um cenário relacionado à classificação e ao controle operacional de algodão.

A Inteligência Artificial generativa foi utilizada como ferramenta de apoio durante o aprendizado, desenvolvimento, revisão e resolução de problemas. O objetivo é continuar aprofundando o entendimento das ferramentas, do código e das decisões técnicas envolvidas no projeto.


## Evidências do projeto

Capturas de tela da arquitetura, execução do pipeline e resultados das camadas Bronze, Silver e Gold.

### Job configurado no Databricks

![Job Databricks](docs/evidencias/01_databricks_job_tasks.png)

### Execução do pipeline no Databricks

![Execução Databricks](docs/evidencias/02_databricks_execucao_sucesso.png)

### Notebooks do projeto

![Notebooks Databricks](docs/evidencias/03_databricks_notebook_lista.png)

### Camada Bronze

![Camada Bronze](docs/evidencias/04_databricks_bronze.png)

### Camada Silver

![Camada Silver](docs/evidencias/05_databricks_silver.png)

### Camada Gold

![Camada Gold](docs/evidencias/06_databricks_gold.png)

### Camada Gold — Distribuição CG

![Distribuição CG](docs/evidencias/07_resultados_gold_distribuicao_cg.png)

### Camada Gold — Qualidade HVI

![Qualidade HVI](docs/evidencias/07_resultados_gold_qualidade_hvi.png)

### Camada Gold — Resumo dos Romaneios

![Resumo dos Romaneios](docs/evidencias/07_resultados_gold_resumo_romaneios.png)

### Execução do Airflow

![Execução Airflow](docs/evidencias/08_airflow_execucao_success.png)

### DAGs do Airflow

![Lista de DAGs do Airflow](docs/evidencias/09_airflow_dag_lista.png)

