{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH AlteryxSelect_394 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_394')}}

),

aka_Server_UYDB_29 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_29')}}

),

Formula_396_0 AS (

  SELECT 
    CAST((
      SUBSTRING(
        CAST((REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(FEC_ULTIMO_DIA AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')) AS string), 
        1, 
        6)
    ) AS string) AS AAAAMM,
    *
  
  FROM aka_Server_UYDB_29 AS in0

),

Join_398_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`Alias_2`, `AAAAMM`)
  
  FROM AlteryxSelect_394 AS in0
  INNER JOIN Formula_396_0 AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

)

SELECT *

FROM Join_398_inner
