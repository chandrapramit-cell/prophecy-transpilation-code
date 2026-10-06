{{
  config({    
    "materialized": "table",
    "alias": var('aka_Server_UYDB_55'),
    "database": var('db_name'),
    "schema": var('schema_name')
  })
}}

WITH AlteryxSelect_315 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_315')}}

)

SELECT *

FROM AlteryxSelect_315
