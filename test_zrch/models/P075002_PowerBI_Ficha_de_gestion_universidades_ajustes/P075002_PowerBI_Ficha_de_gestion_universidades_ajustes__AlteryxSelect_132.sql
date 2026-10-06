{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH aka_Server_UYDB_29 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_29')}}

),

Formula_131_0 AS (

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

AlteryxSelect_132 AS (

  SELECT 
    FEC_ULTIMO_DIA AS ultimo_dia_del_mes,
    AAAAMM AS AAAAMM,
    * EXCEPT (`Alias_2`, `AAAAMM`, `FEC_ULTIMO_DIA`)
  
  FROM Formula_131_0 AS in0

)

SELECT *

FROM AlteryxSelect_132
