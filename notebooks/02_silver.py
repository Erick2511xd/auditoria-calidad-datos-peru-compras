# Databricks notebook source
import warnings
warnings.filterwarnings("ignore", message=".*No Partition Defined for Window.*")

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df = spark.table("workspace.default.bronze_peru_compras")

def evaluar_calidad(df_entrada):
    ventana_orden = Window.partitionBy("ORDEN_ELECTRONICA")
    return (
        df_entrada
        .withColumn("conteo_orden", F.count("ORDEN_ELECTRONICA").over(ventana_orden))
        .withColumn("sub_total_num", F.col("SUB_TOTAL").cast("double"))
        .withColumn("igv_num", F.col("IGV").cast("double"))
        .withColumn("total_num", F.col("TOTAL").cast("double"))
        .withColumn("f_formalizacion", F.to_date(F.substring("FECHA_FORMALIZACION", 1, 10)))
        .withColumn("f_ultimo_estado", F.to_date(F.substring("FECHA_ULTIMO_ESTADO", 1, 10)))
        .withColumn(
            "motivos_rechazo",
            F.array_compact(F.array(
                F.when(F.col("ORDEN_ELECTRONICA").isNull() | (F.col("conteo_orden") > 1), F.lit("ORDEN_DUPLICADA_O_NULA")),
                F.when(F.col("RUC_PROVEEDOR").isNull() | (~F.col("RUC_PROVEEDOR").rlike("^(10|20)\\d{9}$")), F.lit("RUC_PROVEEDOR_INVALIDO")),
                F.when(F.col("RUC_ENTIDAD").isNull() | (~F.col("RUC_ENTIDAD").rlike("^20\\d{9}$")), F.lit("RUC_ENTIDAD_INVALIDO")),
                F.when(
                    F.col("total_num").isNull() | (F.col("total_num") <= 0) |
                    (F.abs((F.coalesce("sub_total_num", F.lit(0)) + F.coalesce("igv_num", F.lit(0))) - F.col("total_num")) > 0.10),
                    F.lit("INCONSISTENCIA_FINANCIERA")
                ),
                F.when(
                    F.col("f_formalizacion").isNull() | F.col("f_ultimo_estado").isNull() | (F.col("f_ultimo_estado") < F.col("f_formalizacion")),
                    F.lit("FECHA_INCONSISTENTE")
                )
            ))
        )
    )

columnas_auxiliares = ["conteo_orden", "sub_total_num", "igv_num", "total_num", "f_formalizacion", "f_ultimo_estado"]

def construir_silver(df_aud, extra_drop=[]):
    return (
        df_aud
        .filter(F.size("motivos_rechazo") == 0)
        .withColumn("SUB_TOTAL", F.col("sub_total_num"))
        .withColumn("IGV", F.col("igv_num"))
        .withColumn("TOTAL", F.col("total_num"))
        .withColumn("FECHA_FORMALIZACION", F.col("f_formalizacion"))
        .withColumn("FECHA_ULTIMO_ESTADO", F.col("f_ultimo_estado"))
        .drop(*(columnas_auxiliares + ["motivos_rechazo"] + extra_drop))
    )

# ---------- DATOS REALES ----------
df_auditoria_real = evaluar_calidad(df)
df_silver = construir_silver(df_auditoria_real)
df_cuarentena = df_auditoria_real.filter(F.size("motivos_rechazo") > 0).drop(*columnas_auxiliares)

df_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.silver_peru_compras")
df_cuarentena.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.quarantine_peru_compras")

# ---------- PRUEBA NEGATIVA: tablas separadas con sufijo _test ----------
ventana_secuencial = Window.orderBy("ORDEN_ELECTRONICA")
df_base_test = (
    df.withColumn("seq_id", F.row_number().over(ventana_secuencial))
    .withColumn("TOTAL_REAL", F.col("TOTAL").cast("double"))
    # 1. RUC proveedor inválido (~352 filas)
    .withColumn("RUC_PROVEEDOR", F.when(F.col("seq_id") % 50 == 0, F.lit("99900011122")).otherwise(F.col("RUC_PROVEEDOR")))
    # 2. Total negativo (~271 filas -> dispara INCONSISTENCIA_FINANCIERA)
    .withColumn("TOTAL", F.when(F.col("seq_id") % 65 == 0, F.lit("-120.00")).otherwise(F.col("TOTAL")))
    # 3. Fecha último estado menor a formalización (~220 filas -> dispara FECHA_INCONSISTENTE)
    .withColumn("FECHA_ULTIMO_ESTADO", F.when(F.col("seq_id") % 80 == 0, F.lit("2020-01-01")).otherwise(F.col("FECHA_ULTIMO_ESTADO")))
    # 4. Descuadre de IGV (~176 filas -> también dispara INCONSISTENCIA_FINANCIERA sin tocar TOTAL)
    .withColumn(
        "IGV",
        F.when(
            (F.col("seq_id") % 100 == 0) & (F.col("seq_id") % 65 != 0),
            (F.col("IGV").cast("double") + 50.0).cast("string")
        ).otherwise(F.col("IGV"))
    )
)

# 5. Órdenes duplicadas (~146 filas originales + 146 copias = ~292 filas -> dispara ORDEN_DUPLICADA_O_NULA)
df_duplicados_test = df_base_test.filter(F.col("seq_id") % 120 == 0)
df_test_negativo = df_base_test.unionByName(df_duplicados_test)
df_auditado = evaluar_calidad(df_test_negativo)
df_silver_test = construir_silver(df_auditado, extra_drop=["seq_id", "TOTAL_REAL"])
df_cuarentena_test = df_auditado.filter(F.size("motivos_rechazo") > 0).drop(*(columnas_auxiliares + ["seq_id"]))

df_silver_test.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.silver_peru_compras_test")
df_cuarentena_test.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.quarantine_peru_compras_test")

# Métrica de detección: registros inyectados esperados vs. detectados en cuarentena
esperados = (
    df_base_test.filter(
        (F.col("seq_id") % 50 == 0) | (F.col("seq_id") % 65 == 0) |
        (F.col("seq_id") % 80 == 0) | (F.col("seq_id") % 100 == 0) |
        (F.col("seq_id") % 120 == 0)
    ).count() + df_duplicados_test.count()
)

print(f"Datos reales -> Silver: {df_silver.count()} | Quarantine: {df_cuarentena.count()}")
print(f"Prueba Negativa -> Silver_test: {df_silver_test.count()} | Quarantine_test: {df_cuarentena_test.count()}")
print(f"Inyectados esperados: {esperados} | Detectados: {df_cuarentena_test.count()}")
