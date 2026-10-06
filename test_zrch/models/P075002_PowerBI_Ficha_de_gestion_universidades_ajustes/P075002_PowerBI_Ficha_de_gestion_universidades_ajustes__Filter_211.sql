{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH DynamicInput_192 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_192') }}

),

Filter_211 AS (

  SELECT * 
  
  FROM DynamicInput_192 AS in0
  
  WHERE (
          NOT(
            CAST(COD_GESTOR AS INTEGER) = 992)
        )

)

SELECT *

FROM Filter_211
