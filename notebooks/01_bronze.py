# Databricks notebook source
from pyspark.sql import functions as F
import unicodedata

RUTA_ORIGEN = "/Volumes/workspace/default/peru_compras/"

df_raw = spark.read.csv(RUTA_ORIGEN, header=True, sep=";", inferSchema=False, encoding="ISO-8859-1")

def quitar_tildes(texto):
    return ''.join(c for c in unicodedata.normalize('NFD', texto) if unicodedata.category(c) != 'Mn')

nuevas_columnas = [quitar_tildes(col) for col in df_raw.columns]
df_bronze = (
    df_raw.toDF(*nuevas_columnas)
    .withColumn("fecha_auditoria", F.current_timestamp())
    .withColumn("archivo_origen", F.col("_metadata.file_name"))
)

df_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.bronze_peru_compras")

print(f"Total de registros consolidados en Capa Bronze: {df_bronze.count()}")
