{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH Filter_211 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Filter_211')}}

),

UniversoGrupode_3 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'UniversoGrupode_3_ref') }}

),

Join_206_left AS (

  SELECT in0.*
  
  FROM Filter_211 AS in0
  ANTI JOIN UniversoGrupode_3 AS in1
     ON (in0.IDF_PERS_ODS = in1.idf_pers_ods)

),

Summarize_183 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_183')}}

),

Join_193_inner AS (

  SELECT 
    in0.* EXCEPT (`COD_UNIV`),
    in1.*
  
  FROM Join_206_left AS in0
  INNER JOIN Summarize_183 AS in1
     ON (in0.COD_UNIV = in1.unicod)

),

Summarize_195 AS (

  SELECT 
    COUNT(
      (
        CASE
          WHEN ((IDF_PERS_ODS IS NULL) OR (CAST(IDF_PERS_ODS AS string) = ''))
            THEN NULL
          ELSE 1
        END
      )) AS cantidad_clientes_por_unicod,
    FEC_DATA AS FEC_DATA,
    unicod AS unicod
  
  FROM Join_193_inner AS in0
  
  GROUP BY 
    FEC_DATA, unicod

),

DynamicInput_192 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_192') }}

),

Filter_207 AS (

  SELECT * 
  
  FROM DynamicInput_192 AS in0
  
  WHERE (CAST((SUBSTRING(COD_SEGMENTO_GEST, 1, 3)) AS string) = '400')

),

Summarize_194 AS (

  SELECT 
    COUNT(DISTINCT IDF_PERS_ODS) AS cantidad_clientes_individuos_rof,
    FEC_DATA AS FEC_DATA
  
  FROM Filter_207 AS in0
  
  GROUP BY FEC_DATA

),

Join_196_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`FEC_DATA`)
  
  FROM Summarize_195 AS in0
  INNER JOIN Summarize_194 AS in1
     ON (in0.FEC_DATA = in1.FEC_DATA)

),

Formula_197_0 AS (

  SELECT 
    CAST((cantidad_clientes_por_unicod / cantidad_clientes_individuos_rof) AS DECIMAL (19, 6)) AS porcentaje_rof,
    *
  
  FROM Join_196_inner AS in0

),

DynamicInput_399 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_399') }}

),

Filter_200_to_Filter_201 AS (

  SELECT * 
  
  FROM DynamicInput_399 AS in0
  
  WHERE (contains(NOM_FICHERO, 'RR05') AND (substring(COD_SEGMENTO_GEST, 1, 3) = '400'))

),

AlteryxSelect_202 AS (

  SELECT 
    FEC_DATA AS FEC_DATA,
    NOM_FICHERO AS NOM_FICHERO,
    IMP_IE_REAL_ML AS IMP_IE_REAL_ML
  
  FROM Filter_200_to_Filter_201 AS in0

),

Formula_203_0 AS (

  SELECT 
    CAST((
      SUBSTRING(
        CAST((REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(FEC_DATA AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')) AS string), 
        1, 
        4)
    ) AS string) AS anio,
    *
  
  FROM AlteryxSelect_202 AS in0

),

Formula_203_1 AS (

  SELECT 
    CAST((
      CONCAT(
        anio, 
        (
          SUBSTRING(
            CAST((
              SUBSTRING(
                CAST((REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(FEC_DATA AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')) AS string), 
                1, 
                6)
            ) AS string), 
            (
              (
                (
                  LENGTH(
                    CAST((
                      SUBSTRING(
                        CAST((REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(FEC_DATA AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')) AS string), 
                        1, 
                        6)
                    ) AS string))
                )
                - 2
              )
              + 1
            ), 
            2)
        ))
    ) AS string) AS AAAAMM,
    *
  
  FROM Formula_203_0 AS in0

),

Summarize_204 AS (

  SELECT 
    SUM(IMP_IE_REAL_ML) AS IMP_IE_REAL_ML,
    FEC_DATA AS FEC_DATA,
    anio AS anio,
    AAAAMM AS AAAAMM
  
  FROM Formula_203_1 AS in0
  
  GROUP BY 
    FEC_DATA, anio, AAAAMM

),

Join_198_inner AS (

  SELECT 
    in0.FEC_DATA AS FEC_DATA,
    in1.AAAAMM AS AAAAMM,
    in0.unicod AS unicod,
    in0.cantidad_clientes_por_unicod AS cantidad_clientes_por_unicod,
    in0.cantidad_clientes_individuos_rof AS cantidad_clientes_individuos_rof,
    in0.porcentaje_rof AS porcentaje_rof,
    in1.IMP_IE_REAL_ML AS IMP_IE_REAL_ML,
    in0.* EXCEPT (`FEC_DATA`, `unicod`, `cantidad_clientes_por_unicod`, `cantidad_clientes_individuos_rof`, `porcentaje_rof`),
    in1.* EXCEPT (`AAAAMM`, `IMP_IE_REAL_ML`, `FEC_DATA`, `anio`)
  
  FROM Formula_197_0 AS in0
  INNER JOIN Summarize_204 AS in1
     ON (in0.FEC_DATA = in1.FEC_DATA)

),

Formula_199_0 AS (

  SELECT 
    CAST((IMP_IE_REAL_ML * porcentaje_rof) AS DECIMAL (24, 6)) AS saldo_resultado_contable_espana,
    CAST('Ajuste Bolson ROF' AS string) AS concepto,
    *
  
  FROM Join_198_inner AS in0

)

SELECT *

FROM Formula_199_0
