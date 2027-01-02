# 🛡️ Auditoría de Calidad de Datos en Databricks: Medallion, Quality Gate y Observabilidad — PERÚ COMPRAS

Pipeline de ingeniería y calidad de datos construido en **Databricks (Serverless)** con **arquitectura Medallion** (`Bronze` → `Silver` / `Quarantine` → `Quality Gate` → `Gold`). Las reglas de calidad se basan en dimensiones de calidad del marco **DAMA-DMBOK2** (unicidad, validez, consistencia, integridad temporal).

El proyecto responde a una pregunta de negocio y cumplimiento público: **¿podemos confiar en los datos abiertos de compras públicas antes de tomar decisiones gerenciales?**

> **Evolución del ecosistema:** este mismo caso también lo reconstruí con **dbt Core, DuckDB, Apache Airflow (probado en local), Docker y GitHub Actions (CI)** en [dbt-medallion-peru-compras](https://github.com/Erick2511xd/dbt-medallion-peru-compras), y como pipeline ETL en Python con pandas, DuckDB y pytest en [ingesta-peru-compras-python](https://github.com/Erick2511xd/ingesta-peru-compras-python).

---

## Resultados en una mirada

| Prueba | Resultado |
| :--- | :--- |
| Datos reales (ago–oct 2026) | **17,623** órdenes auditadas, **0** incumplen las 4 reglas (0.00%) |
| Prueba negativa (anomalías inyectadas por mí) | **958** anomalías esperadas, **958** detectadas (5.44% sobre los 17,623 registros de Bronze) |
| Quality Gate con umbral de 2.00% | Aprueba el lote real; **detiene el Job** y bloquea `03_gold` en la prueba negativa |

> **Cómo leer el 100% de detección:** las 958 anomalías las inyecté yo con reglas conocidas, por lo que esta prueba demuestra que el motor de reglas y la alerta funcionan. No demuestra que los datos reales estén libres de otros tipos de error que no cubrí.

---

## Arquitectura del Pipeline

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "Arial, Helvetica, sans-serif", "fontSize": "15px"}, "flowchart": {"padding": 20, "nodeSpacing": 40, "rankSpacing": 50}}}%%
flowchart LR
    A[("CSV PERÚ COMPRAS<br/>17,623 órdenes")] --> B["01 Bronze<br/>datos crudos"]
    B --> C["02 Silver<br/>4 reglas de calidad"]
    C -->|cumplen| D[("Silver<br/>registros válidos")]
    C -->|incumplen| E[("Quarantine<br/>motivos_rechazo")]
    D --> F{"04 Quality Gate<br/>¿cuarentena > 2%?"}
    E --> F
    F -->|No| G["03 Gold<br/>scorecard"]
    F -->|Sí| H["Job falla<br/>Gold omitido<br/>alerta por correo"]

    classDef ok fill:#d1fae5,stroke:#059669,color:#064e3b
    classDef bad fill:#fee2e2,stroke:#dc2626,color:#7f1d1d
    classDef gate fill:#fef3c7,stroke:#d97706,color:#78350f
    class G,D ok
    class H,E bad
    class F gate
```
```text
Landing (Volume CSV)
       │
       ▼
[ 01_bronze ] ──► workspace.default.bronze_peru_compras
       │          (copia fiel del origen + metadatos de auditoría; se reescribe en cada corrida)
       ▼
[ 02_silver ] ──► Motor de 4 reglas de calidad
       ├──► Válidos   ──► silver_peru_compras (17,623 registros reales)
       └──► Inválidos ──► quarantine_peru_compras (aislamiento + motivos_rechazo)
       │      (siempre genera también las tablas de prueba silver_/quarantine_ + sufijo "_test")
       ▼
[ 04_controls ] ──► Quality Gate (umbral máximo de cuarentena: 2.00%)
       ├──► tasa <= 2.00% ──► aprueba y habilita Gold
       └──► tasa >  2.00% ──► falla controlada (ValueError), 03_gold queda omitido y llega alerta por correo
       │
       ▼
[ 03_gold ] ──► Scorecards de calidad + metadatos en Unity Catalog
```

### Decisiones arquitectónicas

| Dimensión | Elección | Por qué |
| :--- | :--- | :--- |
| **Procesamiento** | Batch | La fuente publica cortes mensuales en archivos planos; no hay flujo continuo que justifique streaming. |
| **Plataforma** | Lakehouse (Databricks, Delta Lake, Unity Catalog) | Permite ingerir archivos en Volumes, validar con PySpark y documentar metadatos en un solo lugar. |
| **Formato** | CSV (`ISO-8859-1`, separador `;`) → Delta | Delta aporta transacciones ACID y esquema controlado a partir de Bronze. |
| **Carga** | Full load (`overwrite`) | Con 17,623 registros, recargar todo es simple, repetible y aplica cualquier cambio de reglas a todo el lote. No usé `MERGE` porque no hay carga incremental real. Con un volumen mayor o archivos nuevos cada día, esta decisión se revisa. |

---

## Fuente de datos y granularidad

* **Portal:** Plataforma Nacional de Datos Abiertos del Perú, conjunto [Órdenes de compra realizadas a través de los Catálogos Electrónicos — Central de Compras](https://www.datosabiertos.gob.pe/dataset/%C3%B3rdenes-de-compra-realizadas-trav%C3%A9s-de-los-cat%C3%A1logos-electr%C3%B3nicos-central-de-compras) (PERÚ COMPRAS).
* **Período:** corte de 3 meses (agosto a octubre de 2026), tres archivos mensuales.
* **Volumen:** 17,623 registros.
* **Granularidad (verificada):** una fila por orden electrónica. El conteo de filas (17,623) coincide con el de `ORDEN_ELECTRONICA` distintas (17,623), por lo que cada orden aparece una sola vez. Cada fila trae entidad compradora, proveedor, montos (`SUB_TOTAL`, `IGV`, `TOTAL`) y fechas de formalización y último estado.

---

## Estructura del repositorio

```text
auditoria-calidad-datos-peru-compras/
├── notebooks/
│   ├── 01_bronze.py        # Ingesta desde Volume + trazabilidad de origen
│   ├── 02_silver.py        # Reglas de calidad, Silver/Quarantine y tablas de prueba _test
│   ├── 03_gold.py          # Scorecards de calidad + documentación en Unity Catalog
│   └── 04_controls.py      # Quality Gate parametrizable
├── images/
│   ├── 01_job_architecture_schedule.png  # Corrida con datos reales (4 tareas en verde)
│   ├── 02_job_runs_history.png           # Historial: corrida verde vs. fallo controlado
│   ├── 03_email_alert_databricks.png     # Alerta por correo
│   ├── 04_quality_gate_error_detail.png  # Detalle del ValueError (umbral 2%)
│   ├── 05_job_run_failed_gate.png        # 04_controls falla y 03_gold queda omitido
│   ├── 06_job_schedule_config.png        # Configuración del Job, schedule y notificaciones
│   └── 07_dashboard_cuarentena_test.png  # Cuarentena por regla (prueba con anomalías inyectadas)
├── Auditoria_Calidad_Datos_Medallion.ipynb  # Versión 1 (monolítica, 759 anomalías), conservada como referencia histórica
└── README.md
```

---

## Reglas de calidad (`02_silver`)

El motor no descarta registros en silencio: cada fila que incumple una o más reglas va a `quarantine_peru_compras` con la lista `motivos_rechazo` para análisis de causa raíz.

1. **Unicidad:** `ORDEN_ELECTRONICA` nula o repetida (`ORDEN_DUPLICADA_O_NULA`).
2. **Validez de RUC (formato):** `RUC_PROVEEDOR` con 11 dígitos que inicien en `10` o `20`; `RUC_ENTIDAD` con 11 dígitos que inicien en `20` (`RUC_PROVEEDOR_INVALIDO`, `RUC_ENTIDAD_INVALIDO`).
3. **Consistencia financiera:** `TOTAL` mayor a cero y `SUB_TOTAL + IGV` igual a `TOTAL` con tolerancia de S/ 0.10 (`INCONSISTENCIA_FINANCIERA`).
4. **Integridad temporal:** fechas válidas y `FECHA_ULTIMO_ESTADO` no anterior a `FECHA_FORMALIZACION` (`FECHA_INCONSISTENTE`).

## Capa Gold (`03_gold`)

| Tabla | Contenido |
| :--- | :--- |
| `gold_resumen_calidad_peru_compras` | Auditados, aprobados y observados de la corrida real |
| `gold_scorecard_calidad_peru_compras` | Registros y monto (S/) por regla incumplida, datos reales (vacío si no hay incumplimientos) |
| `gold_scorecard_prueba_negativa` | Lo mismo para las anomalías inyectadas, usando el monto real (`TOTAL_REAL`) |

Además documenta tablas y la columna `motivos_rechazo` en Unity Catalog con `COMMENT`.

---

## Orquestación, Quality Gate y evidencias

El Job `Job_Auditoria_Peru_Compras` corre en cómputo Serverless con cuatro tareas en este orden: `01_bronze` → `02_silver` → `04_controls` → `03_gold`. Tiene programación diaria configurada a las **06:00 (America/Lima)**, actualmente **pausada** porque la fuente es un corte histórico fijo, y correo automático ante fallos (`On failure`).

El parámetro `sufijo_entorno` define **qué tabla de cuarentena evalúa el Quality Gate**: vacío para los datos reales o `_test` para la prueba negativa. La inyección de anomalías ocurre siempre en `02_silver`, en tablas separadas con sufijo `_test`, sin tocar las tablas reales.

### 1. Configuración del Job
![Configuración del Job](images/06_job_schedule_config.png)

### 2. Corrida con datos reales
Sobre los 17,623 registros reales, 0 quedan en cuarentena (0.00%). El gate aprueba y `03_gold` se ejecuta (duración total: **1m 22s**).

![Corrida exitosa](images/01_job_architecture_schedule.png)

### 3. Prueba negativa (`sufijo_entorno = _test`)
Con las 958 anomalías inyectadas (RUC inválidos, montos negativos, fechas incoherentes y órdenes duplicadas; **5.44%** sobre los 17,623 registros de Bronze), la tasa supera el umbral de 2.00%. `04_controls` lanza un `ValueError`, `03_gold` queda en `Upstream failed` y llega el correo de alerta.

![Grafo de bloqueo](images/05_job_run_failed_gate.png)

![Detalle del error](images/04_quality_gate_error_detail.png)

![Alerta por correo](images/03_email_alert_databricks.png)

*El asunto del correo muestra el ID del Job (362188790195290) como "Untitled"; es el mismo Job de las capturas anteriores.*

![Historial de corridas](images/02_job_runs_history.png)

### 4. Scorecard de cuarentena por regla
Desglose de las **1,438 infracciones acumuladas** sobre los 958 registros únicos aislados en `quarantine_peru_compras_test` (un mismo registro puede incumplir más de una regla simultáneamente). Es el resultado de la prueba con anomalías inyectadas, no de los datos reales:
* `INCONSISTENCIA_FINANCIERA`: **472**
* `RUC_PROVEEDOR_INVALIDO`: **381**
* `FECHA_INCONSISTENTE`: **293**
* `ORDEN_DUPLICADA_O_NULA`: **292**

![Cuarentena por regla (prueba con anomalías inyectadas)](images/07_dashboard_cuarentena_test.png)

---

## Decisiones de diseño y limitaciones

* **La programación diaria es una simulación y está pausada.** Los archivos son un corte histórico fijo; cada corrida procesaría los mismos datos. Dejé el schedule configurado para demostrar la orquestación y lo pausé para no ejecutar el Job sin necesidad. Las corridas que muestro las lancé manualmente.
* **Umbral del Quality Gate (2.00%).** Es un valor inicial que elegí entre lo observado: 0.00% en datos reales y **5.44%** en la prueba negativa. No proviene de un estándar. En un uso real se acordaría con el área usuaria.
* **El gate nunca se disparó con datos reales.** La fuente real tuvo 0% de cuarentena; el bloqueo solo se comprobó con anomalías inyectadas.
* **Tolerancia de redondeo (S/ 0.10).** Medí la mayor diferencia `|SUB_TOTAL + IGV − TOTAL|` en los 17,623 registros: **9.3 × 10⁻¹⁰** (ruido de coma flotante, o sea cero a nivel de céntimo). Mantengo S/ 0.10 como margen conservador ante futuros cortes que pudieran traer redondeos distintos; con esta fuente podría bajarse a S/ 0.01 sin generar falsos positivos.
* **Validación sintáctica de RUC.** Valida longitud y prefijos (`10`/`20`) con regex. No calcula el dígito verificador (módulo 11) ni consulta el padrón de SUNAT.
* **Carga completa.** No es incremental (ver decisiones arquitectónicas).

---

## Cómo reproducir

1. Descargar los CSV del portal y cargarlos en un Volume de Unity Catalog (`/Volumes/workspace/default/peru_compras/`).
2. Importar `notebooks/` al Workspace de Databricks.
3. Crear un Job con las 4 tareas en el orden `01_bronze` → `02_silver` → `04_controls` → `03_gold`, agregar el parámetro `sufijo_entorno` y activar alertas `On failure`.
4. Probar los dos escenarios:
   * **Run now** sin parámetros: corrida verde con datos reales.
   * **Run now with different parameters** con `sufijo_entorno = _test`: el gate falla y `03_gold` queda omitido.
