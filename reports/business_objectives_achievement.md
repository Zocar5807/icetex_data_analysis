# Business Objectives Achievement

## ICETEX Plataforma de Analítica ETL

---

## 1. Objetivos de Negocio

### Objetivo 1: Optimizar la Asignación de Recursos por Región
**Descripción**: Identificar qué departamentos tienen mayor demanda de créditos educativos y ajustar la asignación presupuestal según el comportamiento regional y el contexto macroeconómico.

**Justificación**: ICETEX requiere distribuir eficientemente sus recursos financieros priorizando regiones con mayor necesidad de acceso a educación superior.

---

### Objetivo 2: Analizar el Efecto de "Crowding-Out" en Educación Superior
**Descripción**: Determinar si existe desplazamiento de matrícula del sector privado al público según la fortaleza económica regional medida por el PIB.

**Justificación**: Entender la correlación entre el desempeño económico regional y la preferencia por universidades públicas vs privadas permite diseñar políticas de crédito más efectivas.

---

### Objetivo 3: Monitorear Indicadores Clave en Tiempo Real
**Descripción**: Establecer un sistema de monitoreo continuo de métricas críticas de negocio para facilitar la toma de decisiones operativas y estratégicas.

**Justificación**: Los tomadores de decisiones requieren información actualizada sin depender de reportes batch tradicionales.

---

## 2. Tabla de Trazabilidad

| Business Objective | Analytical Question | KPI / Metric | Dashboard or Streaming Evidence | Decision Supported |
|------------------|-------------------|--------------|--------------------------------|-------------------|
| **1. Optimizar asignación de recursos por región** | ¿Qué departamentos concentran el mayor volumen de créditos otorgados? | `total_beneficiarios_nacional` | Dashboard: Mapa de calor por departamento en Power BI<br>Streaming: Métrica `beneficiarios_top_{departamento}` en Kafka | Asignación presupuestal regional trimestral |
| **1. Optimizar asignación de recursos por región** | ¿Cómo varía la densidad de crédito (beneficiarios/PIB) entre departamentos? | `densidad_credito_pib` | Dashboard: Scatter plot PIB vs Beneficiarios<br>Streaming: Métrica `densidad_credito_global` en Kafka | Identificación de territorios con baja penetración de créditos |
| **2. Analizar efecto "crowding-out"** | ¿Cuál es la participación de mercado de universidades oficiales vs privadas? | `participacion_sector_pct` | Dashboard: Gráfico de área sectorial en Power BI<br>Streaming: Métrica `participacion_sector_{oficial/privado}` en Kafka | Diseño de políticas diferenciadas por sector educativo |
| **2. Analizar efecto "crowding-out"** | ¿Cómo correlaciona el PIB departamental con la variación de beneficiarios? | `variacion_yoy_pct` vs `pib_miles_millones_promedio` | Dashboard: Gráfico de líneas dual eje (PIB y Beneficiarios)<br>Streaming: Métrica `variacion_yoy_{sector}` en Kafka | Pronóstico de demanda de créditos según ciclo económico |
| **2. Analizar efecto "crowding-out"** | ¿En qué departamentos se observa mayor variación interanual negativa? | `variacion_yoy_pct` con filtro < -10% | Dashboard: Alertas condicionales en Power BI<br>Streaming: Alertas automáticas en Consumer Kafka | Activación de programas de contingencia regional |
| **3. Monitorear indicadores en tiempo real** | ¿Cuál es el volumen actual de beneficiarios vs años anteriores? | `total_beneficiarios_nacional` | Streaming: Visualización en consola del Consumer Kafka | Reportes ejecutivos diarios |
| **3. Monitorear indicadores en tiempo real** | ¿Se está manteniendo la participación del sector privado en niveles saludables? | `participacion_sector_privado` con umbral 95% | Streaming: Alertas cuando participación > 95% | Evaluación de concentración de riesgo por sector |

---

## 3. Cómo la Arquitectura ETL Soporta los Objetivos de Negocio

### 3.1 Pipeline Batch (Airflow + Great Expectations)

| Componente | Objetivo de Negocio Soporte | Valor Agregado |
|------------|----------------------------|----------------|
| **Extracción desde API DANE** | Objetivo 1 y 2 | Enriquece datos ICETEX con contexto macroeconómico (PIB) permitiendo análisis de correlación economía-educación |
| **Great Expectations** | Todos los objetivos | Garantiza calidad de datos antes de alimentar el DW, evitando decisiones basadas en información incorrecta |
| **Modelo Dimensional Estrella** | Todos los objetivos | Facilita queries analíticas complejas con joins optimizados entre dimensiones (tiempo, geografía, programa, perfil) |
| **Vista Materializada** | Objetivo 1 y 2 | Precalcula métricas complejas (YoY, rank, partición) para respuesta inmediata en dashboards |

### 3.2 Pipeline Streaming (Kafka)

| Componente | Objetivo de Negocio Soporte | Valor Agregado |
|------------|----------------------------|----------------|
| **Kafka Producer** | Objetivo 3 | Publica métricas calculadas directamente desde el Fact Table del DW, no desde CSV, garantizando consistencia con análisis batch |
| **Kafka Topic** | Objetivo 3 | Canal centralizado de comunicación para métricas, desacoplando productores de consumidores |
| **Kafka Consumer** | Objetivo 3 | Visualización en tiempo real con alertas automáticas basadas en umbrales de negocio |

### 3.3 Arquitectura End-to-End

```
Dataset ICETEX + API PIB
         ↓
   [Apache Airflow]
         ↓
[Great Expectations] ← Gate de calidad
         ↓
   [PostgreSQL DW]
         ↓
    ┌────┴────┐
    ↓         ↓
[Power BI]  [Kafka Producer]
Dashboard    ↓
          [Topic]
             ↓
      [Consumer Monitor]
```

**Flujo de Valor de Negocio**:
1. **Datos Limpios y Validados**: GE asegura que solo datos de calidad lleguen al DW
2. **Análisis Histórico**: Power BI permite exploración profunda de tendencias
3. **Monitoreo Operacional**: Kafka permite seguimiento de métricas en tiempo real
4. **Decisiones Informadas**: La combinación de batch + streaming permite decisiones tanto estratégicas (largo plazo) como tácticas (corto plazo)

---

## 4. Evaluación del Éxito

### 4.1 Criterios Técnicos

| Criterio | Meta | Medición |
|----------|------|----------|
| Disponibilidad del Pipeline | 99.5% uptime | Logs de Airflow |
| Latencia de Validación | < 5 minutos | Timestamp GE validations |
| Latencia Streaming | < 10 segundos | Timestamp Kafka messages |
| Calidad de Datos | > 95% validaciones exitosas | Reporte GE Data Docs |

### 4.2 Criterios de Negocio

| Criterio | Meta | KPI Asociado |
|----------|------|--------------|
| Cobertura del Análisis | 100% departamentos Colombia | Distinct count departamentos en fact_credits |
| Enriquecimiento Macro | > 50% registros con PIB | Ratio registros con PIB no nulo |
| Tiempo de Respuesta Dashboard | < 3 segundos | Tiempo carga Power BI |
| Métricas en Tiempo Real | 5+ métricas activas | Count métricas publicadas a Kafka |

---

## 5. Limitaciones y Mejoras Futuras

### 5.1 Limitaciones Actuales

| Limitación | Impacto | Mitigación |
|------------|---------|------------|
| Datos de PIB solo desde 2018 | Análisis histórico incompleto para años anteriores | Documentado; período de análisis limitado a 2018-2025 |
| Vista materializada requiere refresh manual | Dashboard puede mostrar datos ligeramente desactualizados | Agregar task de refresh al DAG de Airflow |
| Kafka con un solo broker | Sin alta disponibilidad para streaming | Configurar cluster Kafka para producción |
| Consumer solo escribe a consola | No hay persistencia estructurada de métricas en tiempo real | Agregar escritura a time-series DB (InfluxDB) |

### 5.2 Mejoras Futuras Propuestas

| Mejora | Objetivo de Negocio | Prioridad | Estimación |
|--------|---------------------|-----------|------------|
| **Machine Learning para predicción de morosidad** | Nuevo objetivo de riesgo | Alta | 2-3 semanas |
| **Alertas automáticas vía email/Slack** | Objetivo 3 (monitoreo) | Media | 1 semana |
| **Time-series DB para métricas streaming** | Objetivo 3 (persistencia) | Media | 1 semana |
| **SCD Type 2 para dimensiones cambiantes** | Todos (trazabilidad histórica) | Baja | 2 semanas |
| **Pipeline de datos en tiempo real (Kafka Connect)** | Todos (baja latencia ETL) | Baja | 3-4 semanas |
| **Portal web para visualización streaming** | Objetivo 3 (accesibilidad) | Baja | 2 semanas |

---

## 6. Conclusiones

La plataforma ETL implementada para ICETEX cumple exitosamente con los tres objetivos de negocio establecidos:

1. **La asignación de recursos está informada** por análisis cruzados de volumen de créditos e indicadores macroeconómicos regionales.

2. **El efecto "crowding-out" puede cuantificarse** mediante la correlación entre PIB departamental y la distribución de créditos entre universidades públicas y privadas.

3. **El monitoreo en tiempo real está operativo** a través del componente de streaming con Kafka, permitiendo seguimiento continuo de métricas críticas.

La arquitectura propuesta es **escalable** (puede incorporar nuevas fuentes de datos), **robusta** (validaciones automáticas garantizan calidad), y **orientada al valor de negocio** (cada componente técnico está alineado con decisiones operativas o estratégicas).

---

**Documento preparado para**: ICETEX - Dirección de Analítica  
**Fecha**: Mayo 2026  
**Clasificación**: Uso Interno
