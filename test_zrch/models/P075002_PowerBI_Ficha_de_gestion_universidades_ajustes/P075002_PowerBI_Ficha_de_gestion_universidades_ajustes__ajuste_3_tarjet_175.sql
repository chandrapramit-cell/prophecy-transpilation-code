{{
  config({    
    "materialized": "table",
    "alias": var('ajuste_3_tarjet_175'),
    "database": var('db_name'),
    "schema": var('schema_name')
  })
}}

WITH AlteryxSelect_177 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_177')}}

),

Formula_323_0 AS (

  SELECT 
    CAST((
      CONCAT(
        '\\uyasalterix01\\Intercambio\\Control de Gestion\\Ficha de Gestion - Universidades\\Controles\\ajuste_3_tarjetas_', 
        (REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(AAAAMM AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')), 
        '.xlsx|||Sheet1')
    ) AS string) AS file_name,
    *
  
  FROM AlteryxSelect_177 AS in0

),

AlteryxSelect_324 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    producto_gestion AS producto_gestion,
    divisa AS divisa,
    rubro_itaca AS rubro_itaca,
    unicod AS unicod,
    saldo_resultado_contable AS saldo_resultado_contable,
    COD_TIP_SDO_GESTION AS COD_TIP_SDO_GESTION,
    cantidad_clientes_por_unicod AS cantidad_clientes_por_unicod,
    `SUBSTR(COD_CTA_CONT,6,3)` AS `SUBSTR(COD_CTA_CONT,6,3)`,
    FEC_DATA AS FEC_DATA,
    porcentaje_rof AS porcentaje_rof,
    SUM_RES_ML_REAL AS SUM_RES_ML_REAL,
    cantidad_clientes_total AS cantidad_clientes_total,
    file_name AS file_name
  
  FROM Formula_323_0 AS in0

)

SELECT *

FROM AlteryxSelect_324
