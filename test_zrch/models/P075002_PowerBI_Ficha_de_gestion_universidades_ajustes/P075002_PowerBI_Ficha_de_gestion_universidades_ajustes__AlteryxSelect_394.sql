{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH aka_Server_UYDB_4 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_4')}}

),

Unique_395 AS (

  SELECT * 
  
  FROM aka_Server_UYDB_4 AS in0
  
  QUALIFY ROW_NUMBER() OVER (PARTITION BY AAAAMM ORDER BY AAAAMM) = 1

),

AlteryxSelect_394 AS (

  SELECT AAAAMM AS AAAAMM
  
  FROM Unique_395 AS in0

)

SELECT *

FROM AlteryxSelect_394
