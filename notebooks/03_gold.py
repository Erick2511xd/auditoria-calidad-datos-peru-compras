# Databricks notebook source
from pyspark.sql import functions as F

df_bronze = spark.table("workspace.default.bronze_peru_compras")
df_silver = spark.table("workspace.default.silver_peru_compras")
df_cuarentena = spark.table("workspace.default.quarantine_peru_compras")
df_cuarentena_test = spark.table("workspace.default.quarantine_peru_compras_test")

# 1) Resumen ejecutivo de la corrida real (1 fila)
resumen = spark.createDataFrame(
    [(df_bronze.count(), df_silver.count(), df_cuarentena.count())],
    "registros_auditados long, aprobados long, observados long"
)
resumen.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_resumen_calidad_peru_compras")

# 2) Scorecard de anomalías REALES
gold_real = (
    df_cuarentena
    .withColumn("tipo_anomalia", F.explode("motivos_rechazo"))
    .groupBy("tipo_anomalia")
    .agg(
        F.count("*").alias("registros_afectados"),
        F.round(F.sum(F.coalesce(F.col("TOTAL").cast("double"), F.lit(0.0))), 2).alias("monto_observado_soles")
    )
    .orderBy(F.desc("registros_afectados"))
)
gold_real.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_scorecard_calidad_peru_compras")

# 3) Scorecard de la PRUEBA NEGATIVA
gold_test = (
    df_cuarentena_test
    .withColumn("tipo_anomalia", F.explode("motivos_rechazo"))
    .groupBy("tipo_anomalia")
    .agg(
        F.count("*").alias("registros_detectados"),
        F.round(F.sum(F.coalesce(F.col("TOTAL_REAL"), F.lit(0.0))), 2).alias("monto_real_afectado_soles")
    )
    .orderBy(F.desc("registros_detectados"))
)
gold_test.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_scorecard_prueba_negativa")

# 4) Gobierno de Datos y Metadatos en Unity Catalog
tablas = {
    "silver_peru_compras": "Capa Silver (datos reales): órdenes de compra reales de PERÚ COMPRAS (ago a oct 2026) que cumplen las reglas de calidad.",
    "quarantine_peru_compras": "Capa Quarantine (datos reales): órdenes reales observadas, con la lista de reglas incumplidas para auditoría y RCA.",
    "gold_resumen_calidad_peru_compras": "Capa Gold: resumen de la corrida real (registros auditados, aprobados y observados).",
    "gold_scorecard_calidad_peru_compras": "Capa Gold: frecuencia y monto en soles por tipo de anomalía detectada en los datos reales.",
    "silver_peru_compras_test": "PRUEBA NEGATIVA: Silver generado con anomalías inyectadas a propósito. No usar como dato real.",
    "quarantine_peru_compras_test": "PRUEBA NEGATIVA: registros con anomalías inyectadas y aislados por el motor de reglas. No son errores reales.",
    "gold_scorecard_prueba_negativa": "PRUEBA NEGATIVA: scorecard de las anomalías inyectadas y detectadas por tipo de regla."
}
for t, c in tablas.items():
    spark.sql(f"COMMENT ON TABLE workspace.default.{t} IS '{c}'")

for t in ["quarantine_peru_compras", "quarantine_peru_compras_test"]:
    spark.sql(f"ALTER TABLE workspace.default.{t} ALTER COLUMN motivos_rechazo COMMENT 'Lista (array) de reglas de calidad DAMA incumplidas por la orden electrónica.'")

print("Capa Gold y metadatos en Unity Catalog actualizados correctamente.")
