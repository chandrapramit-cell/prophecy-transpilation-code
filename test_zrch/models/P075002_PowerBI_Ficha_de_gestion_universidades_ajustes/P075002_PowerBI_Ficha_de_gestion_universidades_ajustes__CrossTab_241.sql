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

AlteryxSelect_239 AS (

  SELECT * EXCEPT (`ultimo_dia_del_mes`)
  
  FROM AppendFields_134 AS in0

),

Formula_242_0 AS (

  SELECT 
    CAST('AAAAMM' AS string) AS name,
    *
  
  FROM AlteryxSelect_239 AS in0

),

CrossTab_241 AS (

  SELECT *
  
  FROM (
    SELECT 
      cod_cta_cont,
      name,
      AAAAMM
    
    FROM Formula_242_0 AS in0
  )
  PIVOT (
    CONCAT_WS(', ', COLLECT_LIST(AAAAMM)) AS Concat
    FOR name
    IN (
      'AAAAMM'
    )
  )

)

SELECT *

FROM CrossTab_241
