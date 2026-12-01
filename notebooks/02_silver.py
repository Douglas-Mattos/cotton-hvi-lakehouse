# Databricks notebook source
# Lendo a tabela Bronze direto do Catalog
df_bronze = spark.table("workspace.algodao_pipeline_v2.bronze_lotes_algodao")

display(df_bronze)

# COMMAND ----------

from pyspark.sql.functions import col, regexp_replace

colunas_decimais = ["liquido", "area", "uhm", "unf", "sfi", "str_val", "elg", "mic", "rd", "+b", "sci", "tr"]

df_silver = df_bronze

for coluna in colunas_decimais:
    df_silver = df_silver.withColumn(
        coluna, 
        regexp_replace(col(coluna), ",", ".").cast("double")
    )

df_silver = df_silver.withColumn("mat", col("mat").cast("int"))
df_silver = df_silver.withColumn("romaneio", col("romaneio").cast("int"))

display(df_silver)

# COMMAND ----------

from pyspark.sql.functions import format_number, col

# Definindo quantas casas decimais cada característica técnica geralmente usa no HVI
df_visualizacao = df_silver.select(
    "produtor", "romaneio", "fardo",
    format_number(col("liquido"), 2).alias("liquido"),
    format_number(col("area"), 1).alias("area"),
    format_number(col("uhm"), 2).alias("uhm"),
    format_number(col("unf"), 1).alias("unf"),
    format_number(col("sfi"), 1).alias("sfi"),
    format_number(col("str_val"), 1).alias("str"),
    format_number(col("elg"), 1).alias("elg"),
    format_number(col("mic"), 2).alias("mic"),
    format_number(col("rd"), 1).alias("rd"),
    format_number(col("+b"), 1).alias("+b"),
    "cg", "mat",
    format_number(col("sci"), 1).alias("sci"),
    format_number(col("tr"), 1).alias("tr"),
)

display(df_visualizacao)

# COMMAND ----------

df_silver.write.mode("overwrite").saveAsTable("workspace.algodao_pipeline_v2.silver_lotes_algodao")

print("Tabela Silver salva com sucesso!")

# COMMAND ----------

df_silver = spark.table(
    "workspace.algodao_pipeline_v2.silver_lotes_algodao"
)

df_silver.printSchema()