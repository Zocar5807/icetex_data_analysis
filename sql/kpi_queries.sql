-- =============================================================================
-- ICETEX Plataforma de Datos - Consultas de KPIs de Negocio
-- =============================================================================
--
-- Propósito:
--   Conjunto de consultas SQL que calculan los indicadores clave de negocio
--   definidos en la capa analítica. Estas consultitas alimentan el dashboard
--   en Power BI y sirven como referencia para el componente de streaming Kafka.
--
-- Fuentes:
--   - fact_credits: Tabla de hechos principal
--   - dim_period, dim_geography, dim_program, dim_student_profile: Dimensiones
--   - mv_impacto_macro_desplazamiento: Vista materializada analítica
--
-- Dependencias:
--   Ejecutar sql/create_tables.sql y sql/alter_schema.sql primero.
--   Ejecutar sql/create_datamart_views.sql para la vista materializada.
-- =============================================================================


-- =============================================================================
-- BLOQUE 1: KPIs DE VOLUMEN Y COBERTURA
-- =============================================================================

-- KPI 1.1: Total de nuevos beneficiarios por año
-- Objetivo: Monitorear la cobertura del programa año a año
SELECT
    dp.vigencia,
    SUM(fc.total_nuevos_beneficiarios)   AS total_beneficiarios,
    LAG(SUM(fc.total_nuevos_beneficiarios)) OVER (ORDER BY dp.vigencia) AS beneficiarios_anio_anterior,
    ROUND(
        (SUM(fc.total_nuevos_beneficiarios)
         - LAG(SUM(fc.total_nuevos_beneficiarios)) OVER (ORDER BY dp.vigencia))
        * 100.0
        / NULLIF(LAG(SUM(fc.total_nuevos_beneficiarios)) OVER (ORDER BY dp.vigencia), 0),
        2
    ) AS variacion_yoy_pct
FROM fact_credits   fc
JOIN dim_period     dp ON fc.sk_period = dp.sk_period
GROUP BY dp.vigencia
ORDER BY dp.vigencia;


-- KPI 1.2: Distribución de beneficiarios por sector IES (OFICIAL vs PRIVADO)
-- Objetivo: Medir el efecto de desplazamiento entre sectores
SELECT
    dp.vigencia,
    dpr.sector_ies,
    SUM(fc.total_nuevos_beneficiarios)                                        AS total_beneficiarios,
    ROUND(
        SUM(fc.total_nuevos_beneficiarios) * 100.0
        / SUM(SUM(fc.total_nuevos_beneficiarios)) OVER (PARTITION BY dp.vigencia),
        2
    )                                                                          AS participacion_pct
FROM fact_credits   fc
JOIN dim_period     dp  ON fc.sk_period  = dp.sk_period
JOIN dim_program    dpr ON fc.sk_program = dpr.sk_program
GROUP BY dp.vigencia, dpr.sector_ies
ORDER BY dp.vigencia, dpr.sector_ies;


-- KPI 1.3: Top 10 departamentos por volumen de créditos (año más reciente)
-- Objetivo: Identificar concentración geográfica del programa
SELECT
    dg.departamento,
    dg.codigo_departamento,
    SUM(fc.total_nuevos_beneficiarios)  AS total_beneficiarios,
    RANK() OVER (ORDER BY SUM(fc.total_nuevos_beneficiarios) DESC) AS ranking
FROM fact_credits   fc
JOIN dim_period     dp ON fc.sk_period     = dp.sk_period
JOIN dim_geography  dg ON fc.sk_geography  = dg.sk_geography
WHERE dp.vigencia = (SELECT MAX(vigencia) FROM dim_period)
GROUP BY dg.departamento, dg.codigo_departamento
ORDER BY total_beneficiarios DESC
LIMIT 10;


-- =============================================================================
-- BLOQUE 2: KPIs DE PERFIL SOCIOECONÓMICO
-- =============================================================================

-- KPI 2.1: Distribución por estrato socioeconómico
-- Objetivo: Verificar que el programa llega a población objetivo (estratos 1-3)
SELECT
    dsp.estrato_socioeconomico,
    SUM(fc.total_nuevos_beneficiarios)                                           AS total_beneficiarios,
    ROUND(
        SUM(fc.total_nuevos_beneficiarios) * 100.0
        / SUM(SUM(fc.total_nuevos_beneficiarios)) OVER (),
        2
    )                                                                             AS participacion_pct,
    CASE
        WHEN dsp.estrato_socioeconomico <= 3 THEN 'Poblacion Objetivo'
        ELSE 'Fuera de Objetivo'
    END                                                                           AS clasificacion
FROM fact_credits         fc
JOIN dim_student_profile  dsp ON fc.sk_student_profile = dsp.sk_student_profile
GROUP BY dsp.estrato_socioeconomico
ORDER BY dsp.estrato_socioeconomico;


-- KPI 2.2: Distribución por género
-- Objetivo: Evaluar equidad de género en el acceso al crédito
SELECT
    dsp.sexo_al_nacer,
    SUM(fc.total_nuevos_beneficiarios)                                           AS total_beneficiarios,
    ROUND(
        SUM(fc.total_nuevos_beneficiarios) * 100.0
        / SUM(SUM(fc.total_nuevos_beneficiarios)) OVER (),
        2
    )                                                                             AS participacion_pct
FROM fact_credits         fc
JOIN dim_student_profile  dsp ON fc.sk_student_profile = dsp.sk_student_profile
GROUP BY dsp.sexo_al_nacer
ORDER BY total_beneficiarios DESC;


-- KPI 2.3: Distribución por nivel de formación
-- Objetivo: Entender preferencias de nivel académico financiado
SELECT
    dpr.nivel_formacion,
    SUM(fc.total_nuevos_beneficiarios)                                           AS total_beneficiarios,
    ROUND(
        SUM(fc.total_nuevos_beneficiarios) * 100.0
        / SUM(SUM(fc.total_nuevos_beneficiarios)) OVER (),
        2
    )                                                                             AS participacion_pct
FROM fact_credits   fc
JOIN dim_program    dpr ON fc.sk_program = dpr.sk_program
GROUP BY dpr.nivel_formacion
ORDER BY total_beneficiarios DESC;


-- =============================================================================
-- BLOQUE 3: KPIs MACROECONÓMICOS (EFECTO CROWDING-OUT)
-- =============================================================================

-- KPI 3.1: Correlación PIB vs Beneficiarios por departamento y año
-- Objetivo: Cuantificar el efecto de desplazamiento macroeconómico
-- Fuente: Vista materializada (precalculada)
SELECT
    vigencia,
    departamento,
    sector_ies,
    total_beneficiarios,
    pib_miles_millones_promedio,
    densidad_credito_pib,
    variacion_yoy_pct,
    variacion_yoy_pib_pct,
    participacion_sector_pct
FROM mv_impacto_macro_desplazamiento
WHERE pib_miles_millones_promedio IS NOT NULL
ORDER BY vigencia, total_beneficiarios DESC;


-- KPI 3.2: Departamentos con mayor caída de beneficiarios vs crecimiento de PIB
-- Objetivo: Identificar regiones con posible efecto crowding-out pronunciado
SELECT
    vigencia,
    departamento,
    sector_ies,
    variacion_yoy_pct          AS caida_beneficiarios_pct,
    variacion_yoy_pib_pct      AS crecimiento_pib_pct,
    densidad_credito_pib
FROM mv_impacto_macro_desplazamiento
WHERE variacion_yoy_pct < -5
  AND variacion_yoy_pib_pct > 0
  AND pib_miles_millones_promedio IS NOT NULL
ORDER BY caida_beneficiarios_pct ASC
LIMIT 20;


-- KPI 3.3: Densidad de crédito (beneficiarios por billón de PIB) - nacional
-- Objetivo: Medir eficiencia del programa en contexto económico
SELECT
    vigencia,
    ROUND(AVG(densidad_credito_pib), 4)    AS densidad_promedio_nacional,
    MIN(densidad_credito_pib)              AS densidad_minima,
    MAX(densidad_credito_pib)              AS densidad_maxima,
    STDDEV(densidad_credito_pib)           AS desviacion_estandar
FROM mv_impacto_macro_desplazamiento
WHERE pib_miles_millones_promedio IS NOT NULL
GROUP BY vigencia
ORDER BY vigencia;


-- =============================================================================
-- BLOQUE 4: KPIs PARA STREAMING (KAFKA)
-- =============================================================================
-- Estas consultas son la fuente para el kafka/producer_metrics.py.
-- Se ejecutan periódicamente para publicar métricas al tópico icetex-metrics.

-- Métrica Kafka 1: Resumen ejecutivo del año más reciente
SELECT
    SUM(total_beneficiarios)             AS total_beneficiarios_nacional,
    ROUND(AVG(pib_miles_millones_promedio), 2) AS pib_promedio_nacional,
    ROUND(
        SUM(total_beneficiarios) * 1.0
        / NULLIF(AVG(pib_miles_millones_promedio), 0),
        4
    )                                    AS densidad_credito_global
FROM mv_impacto_macro_desplazamiento
WHERE vigencia = (SELECT MAX(vigencia) FROM mv_impacto_macro_desplazamiento);


-- Métrica Kafka 2: Participación por sector en el año más reciente
SELECT
    sector_ies,
    SUM(total_beneficiarios)             AS total_beneficiarios,
    ROUND(AVG(participacion_sector_pct), 2)  AS participacion_promedio,
    ROUND(AVG(variacion_yoy_pct), 2)         AS variacion_yoy_promedio
FROM mv_impacto_macro_desplazamiento
WHERE vigencia = (SELECT MAX(vigencia) FROM mv_impacto_macro_desplazamiento)
GROUP BY sector_ies;


-- Métrica Kafka 3: Top 5 departamentos por volumen (sector privado, año reciente)
SELECT
    departamento,
    total_beneficiarios,
    pib_miles_millones_promedio,
    densidad_credito_pib,
    rank_depto_por_sector
FROM mv_impacto_macro_desplazamiento
WHERE vigencia  = (SELECT MAX(vigencia) FROM mv_impacto_macro_desplazamiento)
  AND sector_ies = 'PRIVADO'
ORDER BY total_beneficiarios DESC
LIMIT 5;


-- =============================================================================
-- BLOQUE 5: CONSULTAS DE INTEGRIDAD Y AUDITORÍA
-- =============================================================================

-- Auditoría 5.1: Conteo de registros por tabla
SELECT 'dim_period'         AS tabla, COUNT(*) AS registros FROM dim_period
UNION ALL
SELECT 'dim_geography',              COUNT(*)              FROM dim_geography
UNION ALL
SELECT 'dim_program',                COUNT(*)              FROM dim_program
UNION ALL
SELECT 'dim_student_profile',        COUNT(*)              FROM dim_student_profile
UNION ALL
SELECT 'fact_credits',               COUNT(*)              FROM fact_credits
UNION ALL
SELECT 'mv_impacto_macro_*',         COUNT(*)
    FROM mv_impacto_macro_desplazamiento
ORDER BY tabla;


-- Auditoría 5.2: Cobertura de datos macroeconómicos en fact_credits
SELECT
    dp.vigencia,
    COUNT(*)                                                               AS total_filas,
    COUNT(fc.pib_miles_millones)                                          AS filas_con_pib,
    ROUND(COUNT(fc.pib_miles_millones) * 100.0 / COUNT(*), 1)            AS cobertura_pib_pct
FROM fact_credits  fc
JOIN dim_period    dp ON fc.sk_period = dp.sk_period
GROUP BY dp.vigencia
ORDER BY dp.vigencia;


-- Auditoría 5.3: Verificación de integridad referencial
-- Detecta filas huérfanas en fact_credits (no deberían existir si FK constraints están activas)
SELECT 'fact_sin_period'    AS problema, COUNT(*) AS filas_afectadas
FROM fact_credits fc
LEFT JOIN dim_period dp ON fc.sk_period = dp.sk_period
WHERE dp.sk_period IS NULL
UNION ALL
SELECT 'fact_sin_geography',            COUNT(*)
FROM fact_credits fc
LEFT JOIN dim_geography dg ON fc.sk_geography = dg.sk_geography
WHERE dg.sk_geography IS NULL
UNION ALL
SELECT 'fact_sin_program',              COUNT(*)
FROM fact_credits fc
LEFT JOIN dim_program dpr ON fc.sk_program = dpr.sk_program
WHERE dpr.sk_program IS NULL
UNION ALL
SELECT 'fact_sin_student_profile',      COUNT(*)
FROM fact_credits fc
LEFT JOIN dim_student_profile dsp ON fc.sk_student_profile = dsp.sk_student_profile
WHERE dsp.sk_student_profile IS NULL;
