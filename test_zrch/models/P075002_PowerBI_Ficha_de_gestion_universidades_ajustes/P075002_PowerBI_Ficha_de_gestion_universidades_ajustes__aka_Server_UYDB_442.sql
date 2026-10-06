{{
  config({    
    "materialized": "table",
    "alias": var('aka_Server_UYDB_442'),
    "database": var('db_name'),
    "schema": var('schema_name')
  })
}}

WITH AlteryxSelect_315 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_315')}}

),

Summarize_441 AS (

  SELECT DISTINCT AAAAMM AS AAAAMM
  
  FROM AlteryxSelect_315 AS in0

)

SELECT *

FROM Summarize_441
