{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH DynamicInput_147 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_147') }}

),

Summarize_266 AS (

  SELECT 
    SUM(CAST(SUM_RES_ML_REAL AS DECIMAL (19, 9))) AS Sum_SUM_RES_ML_REAL,
    FEC_DATA AS FEC_DATA
  
  FROM DynamicInput_147 AS in0
  
  GROUP BY FEC_DATA

)

SELECT *

FROM Summarize_266
