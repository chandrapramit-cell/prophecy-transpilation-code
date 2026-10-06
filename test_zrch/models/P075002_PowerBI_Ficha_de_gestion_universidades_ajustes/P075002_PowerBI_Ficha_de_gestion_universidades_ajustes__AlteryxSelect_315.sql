{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH AlteryxSelect_177 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_177')}}

),

Formula_199_0 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Formula_199_0')}}

),

AlteryxSelect_302 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    unicod AS unicod,
    saldo_resultado_contable_espana AS saldo_resultado_contable_espana,
    concepto AS concepto,
    * EXCEPT (`FEC_DATA`, 
    `cantidad_clientes_por_unicod`, 
    `cantidad_clientes_individuos_rof`, 
    `porcentaje_rof`, 
    `IMP_IE_REAL_ML`, 
    `AAAAMM`, 
    `unicod`, 
    `saldo_resultado_contable_espana`, 
    `concepto`)
  
  FROM Formula_199_0 AS in0

),

Summarize_181 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_181')}}

),

Summarize_317 AS (

  SELECT 
    last(codigo_universitario) AS codigo_universitario,
    last(clasificacion) AS clasificacion,
    AAAAMM AS AAAAMM,
    unicod AS unicod
  
  FROM Summarize_181 AS in0
  
  GROUP BY 
    AAAAMM, unicod

),

AlteryxSelect_127 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_127')}}

),

AlteryxSelect_305 AS (

  SELECT * EXCEPT (`tipo_de_seguro`, `clientes_por_unicod`, `cantidad_total_clientes`, `porcentaje`, `importe_para_ajustar`)
  
  FROM AlteryxSelect_127 AS in0

),

Formula_306_0 AS (

  SELECT 
    CAST('I0322' AS string) AS rubro_itaca,
    CAST('Ajuste Bolson Comisiones Seguros' AS string) AS concepto,
    *
  
  FROM AlteryxSelect_305 AS in0

),

AlteryxSelect_307 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    rubro_itaca AS rubro_itaca,
    producto_gestion AS producto_gestion,
    divisa AS divisa,
    codigo_universitario AS unicod,
    saldo_resultado_contable_espana AS saldo_resultado_contable_espana,
    concepto AS concepto,
    * EXCEPT (`AAAAMM`, 
    `rubro_itaca`, 
    `producto_gestion`, 
    `divisa`, 
    `saldo_resultado_contable_espana`, 
    `concepto`, 
    `codigo_universitario`)
  
  FROM Formula_306_0 AS in0

),

AlteryxSelect_298 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_298')}}

),

AlteryxSelect_312 AS (

  SELECT * EXCEPT (`rt_pasivos_medios_de_pagos_estudiantes`, `peso_porcentual`)
  
  FROM AlteryxSelect_298 AS in0

),

Formula_313_0 AS (

  SELECT 
    CAST('A032' AS string) AS rubro_itaca,
    CAST('Ajuste RT Pasivo MP' AS string) AS concepto,
    CAST('' AS string) AS producto_gestion,
    *
  
  FROM AlteryxSelect_312 AS in0

),

AlteryxSelect_314 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    rubro_itaca AS rubro_itaca,
    producto_gestion AS producto_gestion,
    unicod AS unicod,
    divisa AS divisa,
    saldo_resultado_transferencia_espana AS saldo_resultado_transferencia_espana,
    concepto AS concepto,
    * EXCEPT (`clasificacion`, 
    `AAAAMM`, 
    `rubro_itaca`, 
    `producto_gestion`, 
    `unicod`, 
    `divisa`, 
    `saldo_resultado_transferencia_espana`, 
    `concepto`)
  
  FROM Formula_313_0 AS in0

),

Formula_303_0 AS (

  SELECT 
    CAST('UYU' AS string) AS divisa,
    CAST('R0520TC' AS string) AS producto_gestion,
    CAST('R052' AS string) AS rubro_itaca,
    *
  
  FROM AlteryxSelect_302 AS in0

),

AlteryxSelect_309 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    rubro_itaca AS rubro_itaca,
    producto_gestion AS producto_gestion,
    unicod AS unicod,
    divisa AS divisa,
    saldo_resultado_contable AS saldo_resultado_contable
  
  FROM AlteryxSelect_177 AS in0

),

Formula_310_0 AS (

  SELECT 
    CAST('Ajuste Bolson Comisiones Tarjetas' AS string) AS concepto,
    *
  
  FROM AlteryxSelect_309 AS in0

),

AlteryxSelect_311 AS (

  SELECT 
    saldo_resultado_contable AS saldo_resultado_contable_espana,
    * EXCEPT (`saldo_resultado_contable`)
  
  FROM Formula_310_0 AS in0

),

Union_308 AS (

  {{
    prophecy_basics.UnionByName(
      ['Formula_303_0', 'AlteryxSelect_307', 'AlteryxSelect_311', 'AlteryxSelect_314'], 
      [
        '[{"name": "divisa", "dataType": "String"}, {"name": "producto_gestion", "dataType": "String"}, {"name": "rubro_itaca", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "saldo_resultado_contable_espana", "dataType": "Decimal(24, 6)"}, {"name": "concepto", "dataType": "String"}]', 
        '[{"name": "AAAAMM", "dataType": "String"}, {"name": "rubro_itaca", "dataType": "String"}, {"name": "producto_gestion", "dataType": "String"}, {"name": "divisa", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "saldo_resultado_contable_espana", "dataType": "Double"}, {"name": "concepto", "dataType": "String"}]', 
        '[{"name": "saldo_resultado_contable_espana", "dataType": "Decimal(24, 6)"}, {"name": "concepto", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "rubro_itaca", "dataType": "String"}, {"name": "producto_gestion", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "divisa", "dataType": "String"}]', 
        '[{"name": "AAAAMM", "dataType": "String"}, {"name": "rubro_itaca", "dataType": "String"}, {"name": "producto_gestion", "dataType": "String"}, {"name": "unicod", "dataType": "String"}, {"name": "divisa", "dataType": "String"}, {"name": "saldo_resultado_transferencia_espana", "dataType": "Decimal(19, 6)"}, {"name": "concepto", "dataType": "String"}]'
      ], 
      'allowMissingColumns'
    )
  }}

),

Join_316_inner AS (

  SELECT 
    in0.AAAAMM AS AAAAMM,
    in0.rubro_itaca AS rubro_itaca,
    in0.producto_gestion AS producto_gestion,
    in0.unicod AS unicod,
    in1.codigo_universitario AS codigo_universitario,
    in1.clasificacion AS clasificacion,
    in0.divisa AS divisa,
    in0.saldo_resultado_contable_espana AS saldo_resultado_contable_espana,
    in0.concepto AS concepto,
    in0.saldo_resultado_transferencia_espana AS saldo_resultado_transferencia_espana,
    in0.* EXCEPT (`AAAAMM`, 
    `rubro_itaca`, 
    `producto_gestion`, 
    `unicod`, 
    `divisa`, 
    `saldo_resultado_contable_espana`, 
    `concepto`, 
    `saldo_resultado_transferencia_espana`),
    in1.* EXCEPT (`codigo_universitario`, `clasificacion`, `AAAAMM`, `unicod`)
  
  FROM Union_308 AS in0
  INNER JOIN Summarize_317 AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.unicod = in1.unicod))

),

AlteryxSelect_315 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    rubro_itaca AS rubro_itaca,
    producto_gestion AS producto_gestion,
    unicod AS unicod,
    codigo_universitario AS codigo_universitario,
    clasificacion AS clasificacion,
    divisa AS divisa,
    saldo_resultado_contable_espana AS saldo_resultado_contable_espana,
    saldo_resultado_transferencia_espana AS saldo_resultado_transferencia_espana,
    concepto AS concepto
  
  FROM Join_316_inner AS in0

)

SELECT *

FROM AlteryxSelect_315
