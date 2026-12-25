# 🛡️ Auditoría de Calidad de Datos, Gobierno y Observabilidad — PERÚ COMPRAS

Pipeline **End-to-End** de ingeniería y calidad de datos construido en **Databricks (Serverless)** bajo la **arquitectura Medallion** (`Bronze` → `Silver` / `Quarantine` → `Quality Gate` → `Gold`) y alineado al marco **DAMA-DMBOK2**.

El proyecto responde a una pregunta crítica de negocio y cumplimiento público: **¿Podemos confiar en los datos abiertos de compras públicas antes de tomar decisiones gerenciales?**

> **Evolución del Ecosistema:** Este proyecto en PySpark/Databricks también fue evolucionado hacia un stack moderno de Analytics Engineering con **dbt Core, DuckDB, Apache Airflow, Docker y GitHub Actions (CI/CD)** en el repositorio [dbt-medallion-peru-compras](https://github.com/Erick2511xd/dbt-medallion-peru-compras).

---

## Arquitectura del Pipeline

```text
Landing (Volume CSV)
       │
       ▼
[ 01_bronze ] ──► workspace.default.bronze_peru_compras (Inmutable + Metadatos de auditoría)
       │
       ▼
[ 02_silver ] ──► Motor de 4 Reglas DAMA-DMBOK2
       ├──► Válidos   ──► workspace.default.silver_peru_compras (17,623 registros reales)
       └──► Inválidos ──► workspace.default.quarantine_peru_compras (Aislamiento + motivos_rechazo)
       │
       ▼
[ 04_controls ] ──► Quality Gate / Circuit Breaker (Umbral máximo de cuarentena: 2.00%)
       ├──► Si tasa <= 2.00% ──► Aprueba y habilita capa Gold
       └──► Si tasa >  2.00% ──► Falla controlada (ValueError), bloquea Gold (Skipped) y alerta por correo
       │
       ▼
[ 03_gold ] ──► Scorecards ejecutivos + Gobierno de Metadatos en Unity Catalog
```

### Decisiones Arquitectónicas

| Dimensión | Elección | Justificación técnica y de negocio |
| :--- | :--- | :--- |
| **Procesamiento** | **Batch** | PERÚ COMPRAS publica cortes mensuales consolidados en archivos planos (no streaming). Un flujo batch programado responde exactamente a la cadencia de la fuente sin consumir cómputo continuo. |
| **Arquitectura** | **Lakehouse** | Uso de Databricks con **Delta Lake** y **Unity Catalog**, permitiendo ingestar archivos crudos en *Volumes*, aplicar validaciones complejas en PySpark y gobernar metadatos en una sola plataforma. |
| **Formato de datos** | **CSV → Delta (Parquet)** | Lectura directa desde CSV (`ISO-8859-1`, separador `;`) en Landing y almacenamiento columnar en **Delta Lake** a partir de Bronze para garantizar transacciones ACID, tipado estricto y evolución de esquema. |
| **Estrategia de carga** | **Full Load (`overwrite`)** | Para un volumen consolidado de **17,623 registros**, la recarga completa en Delta es atómica, idempotente y garantiza que cualquier actualización en las reglas de auditoría se aplique uniformemente sin complejidad innecesaria de `MERGE`. |

---

## Fuente de Datos y Granularidad

* **Portal:** Datos Abiertos de **PERÚ COMPRAS** (Órdenes de Compra Electrónicas formalizadas en Catálogos Electrónicos).
* **Período:** Corte consolidado de 3 meses (**agosto a octubre de 2026**).
* **Volumen:** **17,623 registros** consolidados.
* **Granularidad:** Cada fila representa **una línea/ítem adjudicado dentro de una Orden Electrónica** (`ORDEN_ELECTRONICA`), con información de la entidad compradora, proveedor, montos financieros (`SUB_TOTAL`, `IGV`, `TOTAL`) y fechas de formalización y estado.

---

## Estructura del Repositorio

```text
auditoria-calidad-datos-peru-compras/
├── notebooks/
│   ├── 01_bronze.py                      # Ingesta cruda desde Volume y trazabilidad de origen
│   ├── 02_silver.py                      # Motor de reglas DAMA, bifurcación Silver/Quarantine y entorno _test
│   ├── 03_gold.py                        # Scorecards de calidad y documentación en Unity Catalog
│   └── 04_controls.py                    # Quality Gate parametrizable (Circuit Breaker)
├── images/
│   ├── 01_job_architecture_schedule.png  # Corrida productiva exitosa (4 tareas en verde)
│   ├── 02_job_runs_history.png           # Historial comparativo de corridas (verde vs. fallo controlado)
│   ├── 03_email_alert_databricks.png     # Alerta nativa enviada por correo con bloqueo downstream
│   ├── 04_quality_gate_error_detail.png  # Detalle del ValueError al superar umbral del 2%
│   ├── 05_job_run_failed_gate.png        # Grafo de bloqueo: 04_controls falla y omite 03_gold
│   └── 06_job_schedule_config.png        # Configuración del Workflow, Schedule diario y notificaciones
├── Auditoria_Calidad_Datos_Medallion.ipynb  # Versión v1 original (monolítica, conservada como referencia)
└── README.md
```

---

## Reglas de Calidad Implementadas (Marco DAMA-DMBOK2)

El motor de calidad en `02_silver` evalúa cada registro sin eliminar datos en silencio. Si una fila incumple una o más reglas, se aísla en `quarantine_peru_compras` con el arreglo `motivos_rechazo` para Análisis de Causa Raíz (RCA):

1. **Unicidad (Identificador de Orden):** Detecta registros con `ORDEN_ELECTRONICA` nula o duplicada (`ORDEN_DUPLICADA_O_NULA`).
2. **Validez Tributaria (Formato RUC Perú):** Verifica mediante expresiones regulares que `RUC_PROVEEDOR` cumpla el patrón de 11 dígitos iniciando en `10` o `20` (`^(10|20)\d{9}$`), y que `RUC_ENTIDAD` corresponda a una entidad pública iniciando en `20` (`^20\d{9}$`).
3. **Consistencia Financiera:** Verifica que `TOTAL` sea numérico y mayor a cero, y que `SUB_TOTAL + IGV` coincida con `TOTAL` dentro de una tolerancia de **S/ 0.10** por redondeo decimal (`INCONSISTENCIA_FINANCIERA`).
4. **Integridad Temporal:** Valida que `FECHA_FORMALIZACION` y `FECHA_ULTIMO_ESTADO` sean fechas válidas y que el último estado no sea anterior a la fecha de formalización (`FECHA_INCONSISTENTE`).

---

## Orquestación, Quality Gate y Evidencias de Observabilidad

El flujo está orquestado mediante **Databricks Workflows (`Job_Auditoria_Peru_Compras`)** con cómputo Serverless y un parámetro de ejecución (`sufijo_entorno`) que permite alternar entre datos reales (`""`) y pruebas de estrés (`"_test"`).

### 1. Arquitectura y Programación del Job
Configurado con dependencias secuenciales (`01_bronze` → `02_silver` → `04_controls` → `03_gold`), programación diaria a las **06:00 AM (`America/Lima`)** y notificación automática por correo ante fallos (`On failure`).

![Arquitectura y Schedule del Job](images/06_job_schedule_config.png)

### 2. Corrida Productiva Exitosa (Datos Reales)
Al ejecutar el Job sobre los **17,623 registros reales**, el 100% cumple las reglas de negocio (`0.00%` en cuarentena). El `Quality Gate` aprueba el lote y habilita la escritura en la capa `Gold`.

![Corrida Exitosa](images/01_job_architecture_schedule.png)

### 3. Prueba Negativa y Bloqueo Preventivo (`_test`)
Para validar la observabilidad, se ejecutó el Job con `sufijo_entorno = _test` inyectando **759 anomalías controladas** (RUC inválidos, montos negativos y fechas incoherentes), equivalentes al **4.31%** del lote.

Al superar el umbral permitido del **2.00%**, `04_controls` lanza un `ValueError`, **bloquea automáticamente la ejecución de `03_gold` (`Skipped`)** para evitar contaminar los reportes ejecutivos y dispara la alerta por correo electrónico:

![Grafo de Bloqueo Quality Gate](images/05_job_run_failed_gate.png)

![Detalle del Error Quality Gate](images/04_quality_gate_error_detail.png)

![Alerta por Correo Databricks](images/03_email_alert_databricks.png)

![Historial de Corridas](images/02_job_runs_history.png)

---

## Decisiones de Diseño y Limitaciones Conocidas

* **Simulación productiva del Schedule:** Dado que los archivos de PERÚ COMPRAS corresponden a un corte histórico fijo (3 meses), la programación diaria a las 06:00 AM funciona como demostración de orquestación automatizada en entorno productivo.
* **Umbral de cuarentena parametrizable (2.00%):** Definido como límite inicial de tolerancia para detener el pipeline ante fallos sistémicos; ajustable según acuerdos de nivel de servicio (SLA) con el área usuaria.
* **Validación sintáctica de RUC:** La regla valida longitud y prefijos legales (`10`/`20`) mediante regex, pero no calcula el dígito verificador módulo 11 ni consulta el estado activo/habido en el padrón de SUNAT.
* **Tolerancia de redondeo (S/ 0.10):** Margen definido para absorber diferencias por redondeo decimal entre ítems y totales facturados sin generar falsos positivos.
* **Identificador interno en notificaciones:** En las notificaciones de Databricks Free Edition, el asunto del correo muestra el ID numérico interno del Job asociado al flujo `Job_Auditoria_Peru_Compras`.

---

## Cómo Reproducir el Proyecto

1. **Subir los archivos fuente:** Cargar los CSV de PERÚ COMPRAS en un Volume de Unity Catalog (`/Volumes/workspace/default/peru_compras/`).
2. **Importar los notebooks:** Subir la carpeta `notebooks/` (`01_bronze`, `02_silver`, `03_gold`, `04_controls`) al Workspace de Databricks.
3. **Configurar el Workflow:** Crear un Job en **Jobs & Pipelines** encadenando las 4 tareas en el orden `01_bronze` → `02_silver` → `04_controls` → `03_gold` y activar alertas `On failure`.
4. **Probar ambos escenarios:**
   * Ejecutar **Run now** (sin parámetros) para validar la corrida limpia en verde.
   * Ejecutar **Run now with different parameters** con `sufijo_entorno = _test` para validar el disparo del *Quality Gate* y el bloqueo de `Gold`.
