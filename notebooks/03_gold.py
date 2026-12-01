# Databricks notebook source
# DBTITLE 1,Leitura da tabela Silver.
# Lendo os dados tratados da camada Silver

df_silver = spark.table(
    "workspace.algodao_pipeline_v2.silver_lotes_algodao"
)

display(df_silver)

# COMMAND ----------

# DBTITLE 1,Peso total e quantidade por romaneio.
# 1. Quantidade de Fardos por Romaneio

#Objetivo: contar quantos fardos existem em cada romaneio,
#gerando uma visão resumida para análise comercial.

from pyspark.sql import functions as F

df_gold_romaneios = df_silver.groupBy("romaneio").agg(
    F.count("fardo").alias("qtd_fardos"),
    F.sum("liquido").alias("peso_total"),
    F.round(F.avg("liquido"), 2).alias("peso_medio_fardo")
)

display(df_gold_romaneios)

# COMMAND ----------

# DBTITLE 1,Médias dos indicadores HVI.
df_gold_qualidade = df_silver.groupBy("romaneio").agg(
    # UHM
    F.round(F.avg("uhm"), 2).alias("media_uhm"),
    F.min("uhm").alias("min_uhm"),
    F.max("uhm").alias("max_uhm"),

    # UNF
    F.round(F.avg("unf"), 2).alias("media_unf"),
    F.min("unf").alias("min_unf"),
    F.max("unf").alias("max_unf"),

    # SFI
    F.round(F.avg("sfi"), 2).alias("media_sfi"),
    F.min("sfi").alias("min_sfi"),
    F.max("sfi").alias("max_sfi"),

    # Resistência
    F.round(F.avg("str_val"), 2).alias("media_str"),
    F.min("str_val").alias("min_str"),
    F.max("str_val").alias("max_str"),

    # Alongamento
    F.round(F.avg("elg"), 2).alias("media_elg"),
    F.min("elg").alias("min_elg"),
    F.max("elg").alias("max_elg"),

    # Micronaire
    F.round(F.avg("mic"), 2).alias("media_mic"),
    F.min("mic").alias("min_mic"),
    F.max("mic").alias("max_mic"),

    # Reflectância
    F.round(F.avg("rd"), 2).alias("media_rd"),
    F.min("rd").alias("min_rd"),
    F.max("rd").alias("max_rd"),

    # Amarelecimento
    F.round(F.avg("`+b`"), 2).alias("media_+b"),
    F.min("`+b`").alias("min_+b"),
    F.max("`+b`").alias("max_+b"),

    # Maturidade
    F.round(F.avg("mat"), 2).alias("media_mat"),
    F.min("mat").alias("min_mat"),
    F.max("mat").alias("max_mat"),

    # SCI
    F.round(F.avg("sci"), 2).alias("media_sci"),
    F.min("sci").alias("min_sci"),
    F.max("sci").alias("max_sci"),

    # Trash
    F.round(F.avg("tr"), 2).alias("media_tr"),
    F.min("tr").alias("min_tr"),
    F.max("tr").alias("max_tr")
)

display(df_gold_qualidade)

# COMMAND ----------

df_gold_cg = df_silver.groupBy(
    "romaneio", "cg"
).agg(
    F.count("fardo").alias("qtd_fardos")
).orderBy(
    "romaneio", "cg"
)

display(df_gold_cg)

# COMMAND ----------

from pyspark.sql.window import Window

janela_romaneio = Window.partitionBy("romaneio")

df_gold_cg_analise = df_gold_cg.withColumn(
    "total_fardos",
    F.sum("qtd_fardos").over(janela_romaneio)
).withColumn(
    "participacao_pct",
    F.round(
        F.col("qtd_fardos") / F.col("total_fardos") * 100,
        2
    )
).orderBy(
    "romaneio",
    F.desc("qtd_fardos")
)

display(df_gold_cg_analise)

# COMMAND ----------

# DBTITLE 1,Dispersão dos indicadores HVI
df_gold_dispersao = df_silver.groupBy("romaneio").agg(
    F.round(F.stddev("uhm"), 2).alias("desvio_uhm"),
    F.round(F.stddev("unf"), 2).alias("desvio_unf"),
    F.round(F.stddev("sfi"), 2).alias("desvio_sfi"),
    F.round(F.stddev("str_val"), 2).alias("desvio_str"),
    F.round(F.stddev("elg"), 2).alias("desvio_elg"),
    F.round(F.stddev("mic"), 2).alias("desvio_mic"),
    F.round(F.stddev("rd"), 2).alias("desvio_rd"),
    F.round(F.stddev("`+b`"), 2).alias("desvio_mais_b"),
    F.round(F.stddev("mat"), 2).alias("desvio_mat"),
    F.round(F.stddev("sci"), 2).alias("desvio_sci"),
    F.round(F.stddev("tr"), 2).alias("desvio_tr")
)

display(df_gold_dispersao)

# COMMAND ----------

# DBTITLE 1,verificação de integridade
print("RESUMO DE ROMANEIOS:", df_gold_romaneios.count())

print("QUALIDADE HVI:", df_gold_qualidade.count())

print("DISTRIBUIÇÃO CG:", df_gold_cg_analise.count())

print("DISPERSÃO HVI:", df_gold_dispersao.count())

# COMMAND ----------

# DBTITLE 1,salvar o resumo dos romaneios
df_gold_romaneios.write.mode("overwrite").saveAsTable(
    "workspace.algodao_pipeline_v2.gold_resumo_romaneios"
)

# COMMAND ----------

# DBTITLE 1,gold_resumo_romaneios
df_teste = spark.table(
    "workspace.algodao_pipeline_v2.gold_resumo_romaneios"
)

display(df_teste)

# COMMAND ----------

# DBTITLE 1,qualidade HVI
df_gold_qualidade.write.mode("overwrite").saveAsTable(
    "workspace.algodao_pipeline_v2.gold_qualidade_hvi"
)

# COMMAND ----------

# DBTITLE 1,qualidade_hvi
df_teste_hvi = spark.table(
    "workspace.algodao_pipeline_v2.gold_qualidade_hvi"
)

print("Quantidade de romaneios:", df_teste_hvi.count())

display(df_teste_hvi)

# COMMAND ----------

# DBTITLE 1,distribuição CG
df_gold_cg_analise.write.mode("overwrite").saveAsTable(
    "workspace.algodao_pipeline_v2.gold_distribuicao_cg"
)

# COMMAND ----------

# DBTITLE 1,distribuicao_cg
df_teste_cg = spark.table(
    "workspace.algodao_pipeline_v2.gold_distribuicao_cg"
)

print("Total de registros:", df_teste_cg.count())

display(df_teste_cg)

# COMMAND ----------

df_gold_dispersao.write.mode("overwrite").saveAsTable(
    "workspace.algodao_pipeline_v2.gold_dispersao_hvi"
)

# COMMAND ----------

df_teste_dispersao = spark.table(
    "workspace.algodao_pipeline_v2.gold_dispersao_hvi"
)

print("Quantidade de romaneios:", df_teste_dispersao.count())

display(df_teste_dispersao)

# COMMAND ----------

# DBTITLE 1,existem fardos duplicados?
df_silver.groupBy(
    "romaneio", "fardo"
).count().filter(
    F.col("count") > 1
).display()

# COMMAND ----------

# DBTITLE 1,pesos ausentes
df_silver.filter(
    F.col("liquido").isNull()
).count()

# COMMAND ----------

# DBTITLE 1,todos os romaneios têm 140 fardos?
df_silver.groupBy("romaneio").agg(
    F.count("fardo").alias("qtd_fardos")
).orderBy("romaneio").display()

# COMMAND ----------

# DBTITLE 1,verificar valores HVI ausentes
colunas_hvi = [
    "uhm", "unf", "sfi", "str_val", "elg",
    "mic", "rd", "+b", "mat", "sci", "tr"
]

for coluna in colunas_hvi:
    quantidade = df_silver.filter(
        F.col(f"`{coluna}`").isNull()
    ).count()

    print(coluna, ":", quantidade)

# COMMAND ----------

# DBTITLE 1,Dispersão HVI
df_gold_dispersao.write.mode("overwrite").saveAsTable(
    "workspace.algodao_pipeline_v2.gold_dispersao_hvi"
)

# COMMAND ----------

# DBTITLE 1,verificando Dispersão HVI
df_teste_dispersao = spark.table(
    "workspace.algodao_pipeline_v2.gold_dispersao_hvi"
)

print("Quantidade de romaneios:", df_teste_dispersao.count())

display(df_teste_dispersao)