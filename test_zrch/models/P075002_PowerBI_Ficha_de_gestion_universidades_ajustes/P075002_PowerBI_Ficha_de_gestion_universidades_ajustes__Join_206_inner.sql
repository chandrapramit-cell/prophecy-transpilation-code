{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH UniversoGrupode_3 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'UniversoGrupode_3_ref') }}

),

Filter_211 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Filter_211')}}

),

Join_206_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`idf_pers_ods`)
  
  FROM Filter_211 AS in0
  INNER JOIN UniversoGrupode_3 AS in1
     ON (in0.IDF_PERS_ODS = in1.idf_pers_ods)

)

SELECT *

FROM Join_206_inner
