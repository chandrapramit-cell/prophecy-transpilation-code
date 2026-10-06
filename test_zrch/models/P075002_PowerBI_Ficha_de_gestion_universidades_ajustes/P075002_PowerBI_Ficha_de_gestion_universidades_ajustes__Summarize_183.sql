{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH Summarize_181 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_181')}}

),

Filter_182 AS (

  SELECT * 
  
  FROM Summarize_181 AS in0
  
  WHERE (CAST(codigo_universitario AS string) IN ('E1C', 'E2C', 'E3C', 'P', 'A'))

),

Summarize_183 AS (

  SELECT DISTINCT unicod AS unicod
  
  FROM Filter_182 AS in0

)

SELECT *

FROM Summarize_183
