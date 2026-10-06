{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH DbFileInput_171_171 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'DbFileInput_171_171_ref') }}

),

AlteryxSelect_205 AS (

  SELECT cod_cta_cont AS cod_cta_cont
  
  FROM DbFileInput_171_171 AS in0

),

Formula_188_0 AS (

  SELECT 
    CAST(concat(
      '\'', 
      regexp_replace(regexp_replace(format_number(CAST(cod_cta_cont AS DOUBLE), 0), ',', '__THS__'), '__THS__', ''), 
      '\'') AS STRING) AS comillas,
    CAST('cod_cta_cont' AS string) AS name,
    *
  
  FROM AlteryxSelect_205 AS in0

),

aka_Server_UYDB_29 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_29')}}

),

Formula_185_0 AS (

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

AlteryxSelect_186 AS (

  SELECT 
    FEC_ULTIMO_DIA AS ultimo_dia_del_mes,
    AAAAMM AS AAAAMM,
    * EXCEPT (`Alias_2`, `AAAAMM`, `FEC_ULTIMO_DIA`)
  
  FROM Formula_185_0 AS in0

),

Summarize_181 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_181')}}

),

CrossTab_189 AS (

  SELECT *
  
  FROM (
    SELECT 
      name,
      COMILLAS
    
    FROM Formula_188_0 AS in0
  )
  PIVOT (
    CONCAT_WS(', ', COLLECT_LIST(COMILLAS)) AS Concat
    FOR name
    IN (
      'cod_cta_cont'
    )
  )

),

Summarize_184 AS (

  SELECT DISTINCT AAAAMM AS AAAAMM
  
  FROM Summarize_181 AS in0

),

Join_187_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Summarize_184 AS in0
  INNER JOIN AlteryxSelect_186 AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

AppendFields_190 AS (

  SELECT 
    in0.*,
    in1.*
  
  FROM Join_187_inner AS in0
  LEFT JOIN CrossTab_189 AS in1
     ON TRUE

),

AlteryxSelect_191 AS (

  SELECT * EXCEPT (`AAAAMM`)
  
  FROM AppendFields_190 AS in0

)

SELECT *

FROM AlteryxSelect_191
