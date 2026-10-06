{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH AppendFields_134 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AppendFields_134')}}

),

AlteryxSelect_135 AS (

  SELECT * EXCEPT (`AAAAMM`)
  
  FROM AppendFields_134 AS in0

)

SELECT *

FROM AlteryxSelect_135
