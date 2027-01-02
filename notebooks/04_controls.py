# Databricks notebook source
# Parámetro del Job: dejar vacío "" para los datos reales, o poner "_test" para probar la alerta con las anomalías inyectadasdbutils.widgets.text("sufijo_entorno", "", "Sufijo de entorno (_test o vacío)")
sufijo = dbutils.widgets.get("sufijo_entorno")

tabla_bronze = "workspace.default.bronze_peru_compras"
tabla_quarantine = f"workspace.default.quarantine_peru_compras{sufijo}"

total_auditados = spark.table(tabla_bronze).count()
total_cuarentena = spark.table(tabla_quarantine).count()

tasa_error = (total_cuarentena / total_auditados) * 100 if total_auditados > 0 else 0
UMBRAL_MAXIMO = 2.0  # Tolerancia máxima permitida: 2.0%

modo = "PRUEBA NEGATIVA (_test)" if sufijo == "_test" else "PRODUCCIÓN (Datos Reales)"
modo = "PRUEBA NEGATIVA (_test)" if sufijo == "_test" else "DATOS REALES"
print(f"Total auditados: {total_auditados} | En cuarentena ({tabla_quarantine}): {total_cuarentena}")
print(f"Tasa de error detectada: {tasa_error:.2f}% | Umbral máximo permitido: {UMBRAL_MAXIMO:.2f}%")

if tasa_error > UMBRAL_MAXIMO:
    raise ValueError(
        f"QUALITY GATE FALLIDO: La tasa de cuarentena ({tasa_error:.2f}%) supera el umbral máximo de {UMBRAL_MAXIMO:.2f}%. "
        f"Se aislaron {total_cuarentena} registros en {tabla_quarantine}. Revisar scorecard Gold."
    )

print("QUALITY GATE APROBADO: Los datos cumplen con el umbral de calidad establecido.")
