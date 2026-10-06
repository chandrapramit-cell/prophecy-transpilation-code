{{
  config({    
    "materialized": "table",
    "alias": var('ajuste_4_rt_mdp_299'),
    "database": var('db_name'),
    "schema": var('schema_name')
  })
}}

WITH AlteryxSelect_298 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_298')}}

),

Formula_326_0 AS (

  SELECT 
    CAST((
      CONCAT(
        '\\uyasalterix01\\Intercambio\\Control de Gestion\\Ficha de Gestion - Universidades\\Controles\\ajuste_4_rt_mdp_', 
        (REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(AAAAMM AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')), 
        '.xlsx|||Sheet1')
    ) AS string) AS file_name,
    *
  
  FROM AlteryxSelect_298 AS in0

),

AlteryxSelect_325 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    clasificacion AS clasificacion,
    divisa AS divisa,
    unicod AS unicod,
    rt_pasivos_medios_de_pagos_estudiantes AS rt_pasivos_medios_de_pagos_estudiantes,
    peso_porcentual AS peso_porcentual,
    saldo_resultado_transferencia_espana AS saldo_resultado_transferencia_espana,
    file_name AS file_name
  
  FROM Formula_326_0 AS in0

)

SELECT *

FROM AlteryxSelect_325
