{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH DbFileInput_148_148 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'DbFileInput_148_148_ref') }}

),

AlteryxSelect_153 AS (

  SELECT COD_CONTENIDO AS COD_CONTENIDO
  
  FROM DbFileInput_148_148 AS in0

),

AlteryxSelect_151 AS (

  SELECT * EXCEPT (`cod_cta_cont`, `COD_SEGMENTO_GEST`, `COD_CONTENIDO`)
  
  FROM DbFileInput_148_148 AS in0

),

Filter_157 AS (

  SELECT * 
  
  FROM AlteryxSelect_151 AS in0
  
  WHERE (
          NOT(
            (LENGTH(COD_PRODUCTO_GEST)) = 0)
        )

),

Formula_154_0 AS (

  SELECT 
    CAST(concat(
      '\'', 
      regexp_replace(regexp_replace(format_number(CAST(COD_PRODUCTO_GEST AS DOUBLE), 0), ',', '__THS__'), '__THS__', ''), 
      '\'') AS STRING) AS valor,
    CAST('COD_PRODUCTO_GEST' AS string) AS nombre,
    *
  
  FROM Filter_157 AS in0

),

CrossTab_160 AS (

  SELECT *
  
  FROM (
    SELECT 
      nombre,
      VALOR
    
    FROM Formula_154_0 AS in0
  )
  PIVOT (
    CONCAT_WS(', ', COLLECT_LIST(VALOR)) AS Concat
    FOR nombre
    IN (
      'COD_PRODUCTO_GEST'
    )
  )

),

AlteryxSelect_152 AS (

  SELECT * EXCEPT (`cod_cta_cont`, `COD_PRODUCTO_GEST`, `COD_CONTENIDO`)
  
  FROM DbFileInput_148_148 AS in0

),

Filter_158 AS (

  SELECT * 
  
  FROM AlteryxSelect_152 AS in0
  
  WHERE (NOT(COD_SEGMENTO_GEST IS NULL))

),

Formula_155_0 AS (

  SELECT 
    CAST(concat(
      '\'', 
      regexp_replace(regexp_replace(format_number(CAST(COD_SEGMENTO_GEST AS DOUBLE), 0), ',', '__THS__'), '__THS__', ''), 
      '\'') AS STRING) AS valor,
    CAST('COD_SEGMENTO_GEST' AS string) AS nombre,
    *
  
  FROM Filter_158 AS in0

),

CrossTab_161 AS (

  SELECT *
  
  FROM (
    SELECT 
      nombre,
      VALOR
    
    FROM Formula_155_0 AS in0
  )
  PIVOT (
    CONCAT_WS(', ', COLLECT_LIST(VALOR)) AS Concat
    FOR nombre
    IN (
      'COD_SEGMENTO_GEST'
    )
  )

),

AppendFields_163 AS (

  SELECT 
    in0.*,
    in1.*
  
  FROM CrossTab_160 AS in0
  LEFT JOIN CrossTab_161 AS in1
     ON TRUE

),

Filter_159 AS (

  SELECT * 
  
  FROM AlteryxSelect_153 AS in0
  
  WHERE (
          NOT(
            (LENGTH(COD_CONTENIDO)) = 0)
        )

),

Formula_156_0 AS (

  SELECT 
    CAST(concat(
      '\'', 
      regexp_replace(regexp_replace(format_number(CAST(COD_CONTENIDO AS DOUBLE), 0), ',', '__THS__'), '__THS__', ''), 
      '\'') AS STRING) AS valor,
    CAST('COD_CONTENIDO' AS string) AS nombre,
    *
  
  FROM Filter_159 AS in0

),

CrossTab_162 AS (

  SELECT *
  
  FROM (
    SELECT 
      nombre,
      VALOR
    
    FROM Formula_156_0 AS in0
  )
  PIVOT (
    CONCAT_WS(', ', COLLECT_LIST(VALOR)) AS Concat
    FOR nombre
    IN (
      'COD_CONTENIDO'
    )
  )

),

AppendFields_164 AS (

  SELECT 
    in0.*,
    in1.*
  
  FROM AppendFields_163 AS in0
  LEFT JOIN CrossTab_162 AS in1
     ON TRUE

),

AlteryxSelect_132 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_132')}}

),

AlteryxSelect_166 AS (

  SELECT * EXCEPT (`AAAAMM`)
  
  FROM AlteryxSelect_132 AS in0

),

Formula_167_0 AS (

  SELECT 
    CAST('FEC_DATA' AS string) AS name,
    CAST(concat(
      '\'', 
      regexp_replace(regexp_replace(format_number(CAST(ultimo_dia_del_mes AS DOUBLE), 0), ',', '__THS__'), '__THS__', ''), 
      '\'') AS STRING) AS valor,
    *
  
  FROM AlteryxSelect_166 AS in0

),

CrossTab_168 AS (

  SELECT *
  
  FROM (
    SELECT 
      name,
      VALOR
    
    FROM Formula_167_0 AS in0
  )
  PIVOT (
    CONCAT_WS(', ', COLLECT_LIST(VALOR)) AS Concat
    FOR name
    IN (
      'FEC_DATA'
    )
  )

),

AppendFields_165 AS (

  SELECT 
    in0.*,
    in1.*
  
  FROM AppendFields_164 AS in0
  LEFT JOIN CrossTab_168 AS in1
     ON TRUE

)

SELECT *

FROM AppendFields_165
