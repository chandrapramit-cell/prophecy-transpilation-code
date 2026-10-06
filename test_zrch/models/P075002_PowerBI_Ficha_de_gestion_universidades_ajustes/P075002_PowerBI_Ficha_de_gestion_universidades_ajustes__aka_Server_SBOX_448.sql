{{
  config({    
    "materialized": "table",
    "alias": var('aka_Server_SBOX_448'),
    "database": var('db_name'),
    "schema": var('schema_name')
  })
}}

WITH AlteryxSelect_440 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_440')}}

),

Summarize_446 AS (

  SELECT DISTINCT AAAAMM AS AAAAMM
  
  FROM AlteryxSelect_440 AS in0

)

SELECT *

FROM Summarize_446
