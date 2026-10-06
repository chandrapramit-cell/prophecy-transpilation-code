{{
  config({    
    "materialized": "table",
    "alias": var('ajuste_1_rof_nu_54'),
    "database": var('db_name'),
    "schema": var('schema_name')
  })
}}

WITH Formula_199_0 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Formula_199_0')}}

),

Formula_319_0 AS (

  SELECT 
    CAST((
      CONCAT(
        '\\uyasalterix01\\Intercambio\\Control de Gestion\\Ficha de Gestion - Universidades\\Controles\\ajuste_1_rof_nueva_version_', 
        (REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(AAAAMM AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')), 
        '.xlsx|||Sheet1')
    ) AS string) AS file_name,
    *
  
  FROM Formula_199_0 AS in0

),

AlteryxSelect_320 AS (

  SELECT 
    FEC_DATA AS FEC_DATA,
    AAAAMM AS AAAAMM,
    unicod AS unicod,
    cantidad_clientes_por_unicod AS cantidad_clientes_por_unicod,
    cantidad_clientes_individuos_rof AS cantidad_clientes_individuos_rof,
    porcentaje_rof AS porcentaje_rof,
    IMP_IE_REAL_ML AS IMP_IE_REAL_ML,
    saldo_resultado_contable_espana AS saldo_resultado_contable_espana,
    concepto AS concepto,
    file_name AS file_name
  
  FROM Formula_319_0 AS in0

)

SELECT *

FROM AlteryxSelect_320
