{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH UniversoInstitu_6 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'UniversoInstitu_6_ref') }}

),

AlteryxSelect_13 AS (

  SELECT 
    CAST(idf_pers_ods AS string) AS idf_pers_ods,
    * EXCEPT (`idf_pers_ods`)
  
  FROM UniversoInstitu_6 AS in0

),

DbFileInput_5_5 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'DbFileInput_5_5_ref') }}

),

aka_Server_UYDB_4 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_4')}}

),

Filter_65 AS (

  SELECT * 
  
  FROM aka_Server_UYDB_4 AS in0
  
  WHERE (
          ((NOT(CAST(codigo_universitario AS string) IN ('', '0000'))) OR (codigo_universitario IS NULL))
          AND (es_funcionario = FALSE)
        )

),

Join_14_left AS (

  SELECT in0.*
  
  FROM Filter_65 AS in0
  ANTI JOIN DbFileInput_5_5 AS in1
     ON (in0.codigo_universitario = in1.COD_UNS)

),

Join_16_left AS (

  SELECT in0.*
  
  FROM Join_14_left AS in0
  ANTI JOIN AlteryxSelect_13 AS in1
     ON (in0.idf_pers_ods = in1.idf_pers_ods)

),

UniversoGrupode_3 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'UniversoGrupode_3_ref') }}

),

Join_22_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`idf_pers_ods`)
  
  FROM Join_16_left AS in0
  INNER JOIN UniversoGrupode_3 AS in1
     ON (in0.idf_pers_ods = in1.idf_pers_ods)

),

Formula_24_0 AS (

  SELECT 
    CAST('0400' AS string) AS unicod,
    *
  
  FROM Join_22_inner AS in0

),

Join_14_inner AS (

  SELECT 
    in0.codigo_universitario AS unicod,
    in0.* EXCEPT (`codigo_universitario`),
    in1.* EXCEPT (`COD_UNS`)
  
  FROM Filter_65 AS in0
  INNER JOIN DbFileInput_5_5 AS in1
     ON (in0.codigo_universitario = in1.COD_UNS)

),

Join_8_right AS (

  SELECT in0.*
  
  FROM Join_14_inner AS in0
  ANTI JOIN UniversoGrupode_3 AS in1
     ON (in1.idf_pers_ods = in0.idf_pers_ods)

),

Join_9_inner AS (

  SELECT 
    in0.* EXCEPT (`unicod`),
    in1.* EXCEPT (`idf_pers_ods`)
  
  FROM Join_8_right AS in0
  INNER JOIN AlteryxSelect_13 AS in1
     ON (in0.idf_pers_ods = in1.idf_pers_ods)

),

Join_16_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`idf_pers_ods`)
  
  FROM Join_14_left AS in0
  INNER JOIN AlteryxSelect_13 AS in1
     ON (in0.idf_pers_ods = in1.idf_pers_ods)

),

Union_17 AS (

  {{
    prophecy_basics.UnionByName(
      ['Join_9_inner', 'Join_16_inner'], 
      [
        '[{"name": "AAAAMM", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "es_funcionario", "dataType": "Boolean"}, {"name": "DSC_UNS", "dataType": "String"}, {"name": "UNIVERSIDAD", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "SUBCODIGO", "dataType": "String"}, {"name": "CODIGO UNIVERSIDAD", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "Descripcion Unicod", "dataType": "String"}, {"name": "Universo", "dataType": "String"}]', 
        '[{"name": "AAAAMM", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "es_funcionario", "dataType": "Boolean"}, {"name": "unicod", "dataType": "String"}, {"name": "Descripcion Unicod", "dataType": "String"}, {"name": "Universo", "dataType": "String"}]'
      ], 
      'allowMissingColumns'
    )
  }}

),

AlteryxSelect_12 AS (

  SELECT 
    idf_pers_ods AS idf_pers_ods,
    AAAAMM AS AAAAMM,
    unicod AS unicod,
    `Descripcion Unicod` AS `Descripcion Unicod`,
    Universo AS Universo
  
  FROM Union_17 AS in0

),

Join_9_left AS (

  SELECT in0.*
  
  FROM Join_8_right AS in0
  ANTI JOIN AlteryxSelect_13 AS in1
     ON (in0.idf_pers_ods = in1.idf_pers_ods)

),

Filter_7 AS (

  SELECT * 
  
  FROM Join_9_left AS in0
  
  WHERE (
          (
            (
              NOT(
                CAST((SUBSTRING(codigo_universitario, (((LENGTH(codigo_universitario)) - 1) + 1), 1)) AS string) = '0')
            )
            OR ((SUBSTRING(codigo_universitario, (((LENGTH(codigo_universitario)) - 1) + 1), 1)) IS NULL)
          )
          AND (NOT(codigo_universitario IS NULL))
        )

),

AlteryxSelect_18 AS (

  SELECT * EXCEPT (`DSC_UNS`, `UNIVERSIDAD`, `CODIGO UNIVERSIDAD`, `SUBCODIGO`)
  
  FROM Filter_7 AS in0

),

Formula_19_0 AS (

  SELECT 
    CAST((
      CASE
        WHEN (UPPER(codigo_universitario) = UPPER('E1C'))
          THEN 'Estudiante 1er Ciclo'
        WHEN (UPPER(codigo_universitario) = UPPER('E2C'))
          THEN 'Estudiante 2do Ciclo'
        WHEN (UPPER(codigo_universitario) = UPPER('E3C'))
          THEN 'Estudiante 3er Ciclo'
        WHEN (UPPER(codigo_universitario) = UPPER('P'))
          THEN 'Docente'
        WHEN (UPPER(codigo_universitario) = UPPER('A'))
          THEN 'Administrativo'
        ELSE ''
      END
    ) AS string) AS clasificacion,
    *
  
  FROM AlteryxSelect_18 AS in0

),

Formula_21_0 AS (

  SELECT 
    CAST('Universidad' AS string) AS clasificacion,
    CAST(Universo AS string) AS codigo_universitario,
    *
  
  FROM AlteryxSelect_12 AS in0

),

Join_8_inner AS (

  SELECT 
    in1.DSC_UNS AS DSC_UNS,
    in1.UNIVERSIDAD AS UNIVERSIDAD,
    in1.codigo_universitario AS codigo_universitario,
    in1.`CODIGO UNIVERSIDAD` AS `CODIGO UNIVERSIDAD`,
    in1.AAAAMM AS AAAAMM,
    in1.SUBCODIGO AS SUBCODIGO,
    in1.idf_pers_ods AS idf_pers_ods,
    in1.unicod AS unicod
  
  FROM UniversoGrupode_3 AS in0
  INNER JOIN Join_14_inner AS in1
     ON (in0.idf_pers_ods = in1.idf_pers_ods)

),

Union_23 AS (

  {{
    prophecy_basics.UnionByName(
      ['Join_8_inner', 'Formula_24_0'], 
      [
        '[{"name": "DSC_UNS", "dataType": "String"}, {"name": "UNIVERSIDAD", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "CODIGO UNIVERSIDAD", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "SUBCODIGO", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "unicod", "dataType": "String"}]', 
        '[{"name": "unicod", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "es_funcionario", "dataType": "Boolean"}]'
      ], 
      'allowMissingColumns'
    )
  }}

),

AlteryxSelect_11 AS (

  SELECT 
    idf_pers_ods AS idf_pers_ods,
    AAAAMM AS AAAAMM,
    unicod AS unicod,
    codigo_universitario AS codigo_universitario,
    * EXCEPT (`DSC_UNS`, 
    `UNIVERSIDAD`, 
    `CODIGO UNIVERSIDAD`, 
    `SUBCODIGO`, 
    `idf_pers_ods`, 
    `AAAAMM`, 
    `unicod`, 
    `codigo_universitario`)
  
  FROM Union_23 AS in0

),

Formula_20_0 AS (

  SELECT 
    CAST('Universidad' AS string) AS clasificacion,
    CAST('U - Pub' AS string) AS codigo_universitario,
    * EXCEPT (`codigo_universitario`)
  
  FROM AlteryxSelect_11 AS in0

),

Union_180 AS (

  {{
    prophecy_basics.UnionByName(
      ['Formula_21_0', 'Formula_20_0', 'Formula_19_0'], 
      [
        '[{"name": "clasificacion", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "Descripcion Unicod", "dataType": "String"}, {"name": "Universo", "dataType": "String"}]', 
        '[{"name": "clasificacion", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "es_funcionario", "dataType": "Boolean"}]', 
        '[{"name": "clasificacion", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "es_funcionario", "dataType": "Boolean"}, {"name": "codigo_universitario", "dataType": "String"}]'
      ], 
      'allowMissingColumns'
    )
  }}

),

Summarize_181 AS (

  SELECT 
    first(codigo_universitario) AS codigo_universitario,
    first(clasificacion) AS clasificacion,
    AAAAMM AS AAAAMM,
    idf_pers_ods AS idf_pers_ods,
    unicod AS unicod
  
  FROM Union_180 AS in0
  
  GROUP BY 
    AAAAMM, idf_pers_ods, unicod

)

SELECT *

FROM Summarize_181
