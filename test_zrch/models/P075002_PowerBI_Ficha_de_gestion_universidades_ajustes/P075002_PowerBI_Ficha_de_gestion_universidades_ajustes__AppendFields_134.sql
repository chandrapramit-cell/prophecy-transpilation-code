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

AlteryxSelect_149 AS (

  SELECT * EXCEPT (`COD_PRODUCTO_GEST`, `COD_SEGMENTO_GEST`, `COD_CONTENIDO`)
  
  FROM DbFileInput_148_148 AS in0

),

Filter_234 AS (

  SELECT * 
  
  FROM AlteryxSelect_149 AS in0
  
  WHERE (NOT(cod_cta_cont IS NULL))

),

Formula_137_0 AS (

  SELECT 
    CAST(concat(
      '\'', 
      regexp_replace(regexp_replace(format_number(CAST(cod_cta_cont AS DOUBLE), 0), ',', '__THS__'), '__THS__', ''), 
      '\'') AS STRING) AS comillas,
    CAST('cod_cta_cont' AS string) AS name,
    *
  
  FROM Filter_234 AS in0

),

AlteryxSelect_132 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_132')}}

),

CrossTab_138 AS (

  SELECT *
  
  FROM (
    SELECT 
      name,
      COMILLAS
    
    FROM Formula_137_0 AS in0
  )
  PIVOT (
    CONCAT_WS(', ', COLLECT_LIST(COMILLAS)) AS Concat
    FOR name
    IN (
      'cod_cta_cont'
    )
  )

),

aka_Server_UYDB_4 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_4')}}

),

Summarize_130 AS (

  SELECT DISTINCT AAAAMM AS AAAAMM
  
  FROM aka_Server_UYDB_4 AS in0

),

Join_133_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Summarize_130 AS in0
  INNER JOIN AlteryxSelect_132 AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

AppendFields_134 AS (

  SELECT 
    in0.*,
    in1.*
  
  FROM Join_133_inner AS in0
  LEFT JOIN CrossTab_138 AS in1
     ON TRUE

)

SELECT *

FROM AppendFields_134
