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

DynamicInput_136 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_136') }}

),

Join_236_inner AS (

  SELECT 
    in1.idf_pers_ods AS Right_idf_pers_ods,
    in0.*,
    in1.* EXCEPT (`idf_pers_ods`)
  
  FROM DynamicInput_136 AS in0
  INNER JOIN UniversoGrupode_3 AS in1
     ON (in0.IDF_PERS_ODS = in1.idf_pers_ods)

)

SELECT *

FROM Join_236_inner
