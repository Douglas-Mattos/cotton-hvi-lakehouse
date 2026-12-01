# Databricks notebook source
caminho_volume = "/Volumes/workspace/algodao_pipeline_v2/camada_raw/"
arquivos = dbutils.fs.ls(caminho_volume)
for arquivo in arquivos:
    print(arquivo.name)

# COMMAND ----------

# MAGIC %pip install pdfplumber

# COMMAND ----------

import pdfplumber

caminho_pdf = "/Volumes/workspace/algodao_pipeline_v2/camada_raw/658.pdf"

with pdfplumber.open(caminho_pdf) as pdf:
    for i, pagina in enumerate(pdf.pages):
        texto = pagina.extract_text()
        print(f"--- Página {i+1} ---")
        print(texto[:1000])  # só os primeiros 1000 caracteres pra não poluir a tela
        print()

# COMMAND ----------

import pdfplumber
import re

caminho_volume = "/Volumes/workspace/algodao_pipeline_v2/camada_raw/"
arquivos_pdf = [f.name for f in dbutils.fs.ls(caminho_volume) if f.name.endswith(".pdf")]

todas_linhas = []

for nome_arquivo in arquivos_pdf:
    caminho_completo = caminho_volume + nome_arquivo
    
    with pdfplumber.open(caminho_completo) as pdf:
        # Pega metadados da primeira página (Romaneio, Produtor, Armazém, Safra)
        primeira_pagina = pdf.pages[0].extract_text()
        
        romaneio = re.search(r"Romaneio\s+(\d+)", primeira_pagina).group(1)
        produtor = re.search(r"Produtor\s+(.+)", primeira_pagina).group(1).split("\n")[0].strip()
        armazem = re.search(r"Armazém\s+(.+)", primeira_pagina).group(1).split("\n")[0].strip()
        safra = re.search(r"Safra\s+SAFRA\s+([\d/]+)", primeira_pagina).group(1)
        
        # Agora percorre todas as páginas pra pegar as linhas de fardo
        for pagina in pdf.pages:
            texto = pagina.extract_text()
            linhas = texto.split("\n")
            
            for linha in linhas:
                # Linha de fardo começa com um número de 20 dígitos (código de barras)
                if re.match(r"^\d{20}\s", linha):
                    campos = linha.split()
                    if len(campos) == 15:  # fardo + 14 valores
                        registro = {
                            "nome_arquivo_origem": nome_arquivo,
                            "romaneio": romaneio,
                            "produtor": produtor,
                            "armazem": armazem,
                            "safra": safra,
                            "fardo": campos[0],
                            "liquido": campos[1],
                            "cg": campos[2],
                            "area": campos[3],
                            "uhm": campos[4],
                            "unf": campos[5],
                            "sfi": campos[6],
                            "str_val": campos[7],
                            "elg": campos[8],
                            "mic": campos[9],
                            "rd": campos[10],
                            "+b": campos[11],
                            "mat": campos[12],
                            "sci": campos[13],
                            "tr": campos[14],
                        }
                        todas_linhas.append(registro)

print(f"Total de linhas extraídas: {len(todas_linhas)}")
print(f"Arquivos processados: {len(arquivos_pdf)}")

# COMMAND ----------

df_bronze = spark.createDataFrame(todas_linhas)
display(df_bronze)

# COMMAND ----------

# Reordenando as colunas pra ficar mais legível
ordem_colunas = [
    "produtor", "romaneio", "safra",
    "fardo", "liquido", "area", "uhm", "unf", "sfi", "str_val", "elg", "mic", "rd", "+b", "cg", "mat", "sci", "tr",
    "armazem", "nome_arquivo_origem"
]

df_bronze = df_bronze.select(ordem_colunas)
display(df_bronze)

# COMMAND ----------

# Salvando a tabela Bronze no schema algodao_pipeline_v2
df_bronze.write.mode("overwrite").saveAsTable("workspace.algodao_pipeline_v2.bronze_lotes_algodao")

print("Tabela Bronze salva com sucesso!")