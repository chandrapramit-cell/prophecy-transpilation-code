{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH AlteryxSelect_315 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_315')}}

),

AlteryxSelect_440 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    rubro_itaca AS rubro_itaca,
    producto_gestion AS producto_gestion,
    unicod AS unicod,
    codigo_universitario AS codigo_universitario,
    clasificacion AS clasificacion,
    divisa AS divisa,
    saldo_resultado_contable_espana AS saldo_resultado_contable_espana,
    saldo_resultado_transferencia_espana AS saldo_resultado_transferencia_espana,
    concepto AS concepto
  
  FROM AlteryxSelect_315 AS in0

)

SELECT *

FROM AlteryxSelect_440
