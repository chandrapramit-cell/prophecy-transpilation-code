{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH DynamicInput_147 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_147') }}

),

Formula_268_0 AS (

  SELECT 
    CAST((-1 * CAST(SUM_RES_ML_REAL AS INTEGER)) AS DOUBLE) AS SUM_RES_ML_REAL,
    * EXCEPT (`sum_res_ml_real`)
  
  FROM DynamicInput_147 AS in0

),

AlteryxSelect_170 AS (

  SELECT 
    FEC_DATA AS FEC_DATA,
    COD_PRODUCTO_GEST AS COD_PRODUCTO_GEST,
    COD_DIVISA AS COD_DIVISA,
    COD_ITACA AS COD_ITACA,
    `SUBSTR(COD_CTA_CONT,6,3)` AS `SUBSTR(COD_CTA_CONT,6,3)`,
    COD_TIP_SDO_GESTION AS COD_TIP_SDO_GESTION,
    SUM_RES_ML_REAL AS SUM_RES_ML_REAL
  
  FROM Formula_268_0 AS in0

),

DynamicInput_136 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_136') }}

),

UniversoGrupode_3 AS (

  SELECT * 
  
  FROM {{ source('transpiled_sources', 'UniversoGrupode_3_ref') }}

),

Join_236_left AS (

  SELECT in0.*
  
  FROM DynamicInput_136 AS in0
  ANTI JOIN UniversoGrupode_3 AS in1
     ON (in0.IDF_PERS_ODS = in1.idf_pers_ods)

),

Filter_237 AS (

  SELECT * 
  
  FROM Join_236_left AS in0
  
  WHERE (
          NOT(
            CAST(COD_GESTOR AS INTEGER) = 992)
        )

),

Summarize_183 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_183')}}

),

Join_139_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`COD_UNIV`)
  
  FROM Summarize_183 AS in0
  INNER JOIN Filter_237 AS in1
     ON (in0.unicod = in1.COD_UNIV)

),

Summarize_141 AS (

  SELECT 
    COUNT(DISTINCT IDF_PERS_ODS) AS cantidad_clientes_por_unicod,
    FEC_DATA AS FEC_DATA,
    unicod AS unicod
  
  FROM Join_139_inner AS in0
  
  GROUP BY 
    FEC_DATA, unicod

),

AppendFields_134 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AppendFields_134')}}

),

DynamicInput_238 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_238') }}

),

Filter_267 AS (

  SELECT * 
  
  FROM DynamicInput_238 AS in0
  
  WHERE (
          (
            (
              NOT(
                UPPER(COD_SEG) = UPPER('900'))
            ) OR (COD_SEG IS NULL)
          )
          AND (
                (
                  NOT(
                    UPPER(COD_SEG) = UPPER('99999'))
                ) OR (COD_SEG IS NULL)
              )
        )

),

AlteryxSelect_243 AS (

  SELECT 
    CAST(COD_MES AS string) AS COD_MES,
    Alias_6 AS `COUNT(DISTINCT(A.IDF_CTO_ODS))`,
    * EXCEPT (`COD_MES`, `Alias_6`)
  
  FROM Filter_267 AS in0

),

Join_240_inner AS (

  SELECT 
    in1.ultimo_dia_del_mes AS FEC_DATA,
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `ultimo_dia_del_mes`, `cod_cta_cont`)
  
  FROM AlteryxSelect_243 AS in0
  INNER JOIN AppendFields_134 AS in1
     ON (in0.COD_MES = in1.AAAAMM)

),

Summarize_140 AS (

  SELECT 
    SUM(`COUNT(DISTINCT(A.IDF_CTO_ODS))`) AS cantidad_clientes_total,
    FEC_DATA AS FEC_DATA
  
  FROM Join_240_inner AS in0
  
  GROUP BY FEC_DATA

),

Join_142_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`FEC_DATA`)
  
  FROM Summarize_141 AS in0
  INNER JOIN Summarize_140 AS in1
     ON (CAST(in0.FEC_DATA AS INTEGER) = in1.FEC_DATA)

),

Formula_144_0 AS (

  SELECT 
    CAST((cantidad_clientes_por_unicod / cantidad_clientes_total) AS DECIMAL (19, 6)) AS porcentaje_rof,
    *
  
  FROM Join_142_inner AS in0

),

Join_173_inner AS (

  SELECT 
    in0.FEC_DATA AS FEC_DATA,
    in1.COD_PRODUCTO_GEST AS COD_PRODUCTO_GEST,
    in1.COD_DIVISA AS COD_DIVISA,
    in1.COD_ITACA AS COD_ITACA,
    in1.`SUBSTR(COD_CTA_CONT,6,3)` AS `SUBSTR(COD_CTA_CONT,6,3)`,
    in1.COD_TIP_SDO_GESTION AS COD_TIP_SDO_GESTION,
    in0.unicod AS unicod,
    in0.cantidad_clientes_por_unicod AS cantidad_clientes_por_unicod,
    in0.porcentaje_rof AS porcentaje_rof,
    in1.SUM_RES_ML_REAL AS SUM_RES_ML_REAL,
    in0.cantidad_clientes_total AS cantidad_clientes_total,
    in0.* EXCEPT (`FEC_DATA`, `unicod`, `cantidad_clientes_por_unicod`, `porcentaje_rof`, `cantidad_clientes_total`),
    in1.* EXCEPT (`COD_PRODUCTO_GEST`, 
    `COD_DIVISA`, 
    `COD_ITACA`, 
    `SUBSTR(COD_CTA_CONT,6,3)`, 
    `COD_TIP_SDO_GESTION`, 
    `SUM_RES_ML_REAL`, 
    `FEC_DATA`)
  
  FROM Formula_144_0 AS in0
  INNER JOIN AlteryxSelect_170 AS in1
     ON (in0.FEC_DATA = in1.FEC_DATA)

),

Formula_174_0 AS (

  SELECT 
    CAST((porcentaje_rof * SUM_RES_ML_REAL) AS DECIMAL (24, 6)) AS saldo_resultado_contable,
    CAST((
      SUBSTRING(
        CAST((REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(FEC_DATA AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')) AS string), 
        1, 
        6)
    ) AS string) AS AAAAMM,
    *
  
  FROM Join_173_inner AS in0

),

AlteryxSelect_177 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    COD_PRODUCTO_GEST AS producto_gestion,
    COD_DIVISA AS divisa,
    COD_ITACA AS rubro_itaca,
    unicod AS unicod,
    saldo_resultado_contable AS saldo_resultado_contable,
    COD_TIP_SDO_GESTION AS COD_TIP_SDO_GESTION,
    cantidad_clientes_por_unicod AS cantidad_clientes_por_unicod,
    `SUBSTR(COD_CTA_CONT,6,3)` AS `SUBSTR(COD_CTA_CONT,6,3)`,
    FEC_DATA AS FEC_DATA,
    porcentaje_rof AS porcentaje_rof,
    SUM_RES_ML_REAL AS SUM_RES_ML_REAL,
    cantidad_clientes_total AS cantidad_clientes_total,
    * EXCEPT (`AAAAMM`, 
    `unicod`, 
    `saldo_resultado_contable`, 
    `COD_TIP_SDO_GESTION`, 
    `cantidad_clientes_por_unicod`, 
    `SUBSTR(COD_CTA_CONT,6,3)`, 
    `FEC_DATA`, 
    `porcentaje_rof`, 
    `SUM_RES_ML_REAL`, 
    `cantidad_clientes_total`, 
    `COD_PRODUCTO_GEST`, 
    `COD_DIVISA`, 
    `COD_ITACA`)
  
  FROM Formula_174_0 AS in0

)

SELECT *

FROM AlteryxSelect_177
