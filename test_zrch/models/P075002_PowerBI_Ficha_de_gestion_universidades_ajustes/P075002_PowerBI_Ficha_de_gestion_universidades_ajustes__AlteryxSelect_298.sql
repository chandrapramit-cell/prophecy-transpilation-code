{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH Summarize_181 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_181')}}

),

Filter_265 AS (

  SELECT * 
  
  FROM Summarize_181 AS in0
  
  WHERE (
          NOT(
            UPPER(clasificacion) = UPPER('Universidad'))
        )

),

AlteryxSelect_413 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_413')}}

),

Filter_412 AS (

  SELECT * 
  
  FROM AlteryxSelect_413 AS in0
  
  WHERE (
          (CAST((SUBSTRING(rubro_itaca_balance, 1, 4)) AS string) = 'A032')
          OR (CAST((SUBSTRING(rubro_itaca_balance, 1, 4)) AS string) = 'A042')
        )

),

Join_253_inner AS (

  SELECT 
    in0.AAAAMM AS AAAAMM,
    in0.idf_pers_ods AS idf_pers_ods,
    in0.saldo_final_local AS saldo_final_local,
    in1.unicod AS unicod,
    in1.codigo_universitario AS codigo_universitario,
    in1.clasificacion AS clasificacion,
    in0.divisa AS divisa,
    in0.* EXCEPT (`AAAAMM`, `idf_pers_ods`, `saldo_final_local`, `divisa`),
    in1.* EXCEPT (`unicod`, `codigo_universitario`, `clasificacion`, `AAAAMM`, `idf_pers_ods`)
  
  FROM Filter_412 AS in0
  INNER JOIN Filter_265 AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.idf_pers_ods = in1.idf_pers_ods))

),

Summarize_256 AS (

  SELECT 
    SUM(saldo_final_local) AS cartera_tarjetas_estudiantes,
    AAAAMM AS AAAAMM,
    unicod AS unicod,
    codigo_universitario AS codigo_universitario,
    clasificacion AS clasificacion
  
  FROM Join_253_inner AS in0
  
  GROUP BY 
    AAAAMM, unicod, codigo_universitario, clasificacion

),

Summarize_254 AS (

  SELECT 
    SUM(saldo_final_local) AS cartera_tarjetas_total_banco,
    AAAAMM AS AAAAMM
  
  FROM Filter_412 AS in0
  
  GROUP BY AAAAMM

),

Join_257_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Summarize_256 AS in0
  INNER JOIN Summarize_254 AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

Filter_408 AS (

  SELECT * 
  
  FROM AlteryxSelect_413 AS in0
  
  WHERE ((CAST(rubro_cuenta_contable AS string) IN ('182')) AND (CAST(divisa AS string) IN ('UYU', 'USD')))

),

Summarize_250 AS (

  SELECT 
    SUM(saldo_resultado_transferencia_espana) AS rt_pasivos_medios_de_pago_total_banco,
    AAAAMM AS AAAAMM,
    divisa AS divisa
  
  FROM Filter_408 AS in0
  
  GROUP BY 
    AAAAMM, divisa

),

Summarize_283 AS (

  SELECT 
    SUM(rt_pasivos_medios_de_pago_total_banco) AS rt_pasivos_medios_de_pago_total_banco,
    AAAAMM AS AAAAMM
  
  FROM Summarize_250 AS in0
  
  GROUP BY AAAAMM

),

Join_259_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Summarize_283 AS in0
  INNER JOIN Join_257_inner AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

Summarize_270 AS (

  SELECT 
    MAX(rt_pasivos_medios_de_pago_total_banco) AS rt_pasivos_medios_de_pago_total_banco,
    SUM(cartera_tarjetas_estudiantes) AS cartera_tarjetas_estudiantes,
    MAX(cartera_tarjetas_total_banco) AS cartera_tarjetas_total_banco,
    AAAAMM AS AAAAMM,
    clasificacion AS clasificacion
  
  FROM Join_259_inner AS in0
  
  GROUP BY 
    AAAAMM, clasificacion

),

Formula_271_0 AS (

  SELECT 
    CAST((
      (rt_pasivos_medios_de_pago_total_banco * cartera_tarjetas_estudiantes)
      / cartera_tarjetas_total_banco
    ) AS DECIMAL (19, 6)) AS rt_pasivos_medios_de_pagos_estudiantes,
    *
  
  FROM Summarize_270 AS in0

),

Formula_271_1 AS (

  SELECT 
    CAST((rt_pasivos_medios_de_pagos_estudiantes / rt_pasivos_medios_de_pago_total_banco) AS DECIMAL (19, 6)) AS peso_porcentual,
    *
  
  FROM Formula_271_0 AS in0

),

AlteryxSelect_276 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    clasificacion AS clasificacion,
    rt_pasivos_medios_de_pagos_estudiantes AS rt_pasivos_medios_de_pagos_estudiantes,
    peso_porcentual AS peso_porcentual
  
  FROM Formula_271_1 AS in0

),

Filter_272 AS (

  SELECT * 
  
  FROM Filter_412 AS in0
  
  WHERE (UPPER(divisa) = UPPER('UYU'))

),

Join_245_inner AS (

  SELECT 
    in0.AAAAMM AS AAAAMM,
    in0.idf_pers_ods AS idf_pers_ods,
    in0.saldo_final_local AS saldo_final_local,
    in1.unicod AS unicod,
    in1.codigo_universitario AS codigo_universitario,
    in1.clasificacion AS clasificacion,
    in0.divisa AS divisa,
    in0.* EXCEPT (`AAAAMM`, `idf_pers_ods`, `saldo_final_local`, `divisa`),
    in1.* EXCEPT (`unicod`, `codigo_universitario`, `clasificacion`, `AAAAMM`, `idf_pers_ods`)
  
  FROM Filter_272 AS in0
  INNER JOIN Filter_265 AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.idf_pers_ods = in1.idf_pers_ods))

),

Summarize_248 AS (

  SELECT 
    SUM(saldo_final_local) AS cartera_tarjetas_estudiantes,
    clasificacion AS clasificacion,
    codigo_universitario AS codigo_universitario,
    divisa AS divisa,
    unicod AS unicod,
    AAAAMM AS AAAAMM
  
  FROM Join_245_inner AS in0
  
  GROUP BY 
    clasificacion, codigo_universitario, divisa, unicod, AAAAMM

),

Summarize_246 AS (

  SELECT 
    SUM(saldo_final_local) AS cartera_tarjetas_total_banco,
    AAAAMM AS AAAAMM,
    divisa AS divisa
  
  FROM Filter_272 AS in0
  
  GROUP BY 
    AAAAMM, divisa

),

Join_249_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `divisa`)
  
  FROM Summarize_248 AS in0
  INNER JOIN Summarize_246 AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.divisa = in1.divisa))

),

Join_251_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `divisa`)
  
  FROM Summarize_250 AS in0
  INNER JOIN Join_249_inner AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.divisa = in1.divisa))

),

Summarize_273 AS (

  SELECT 
    MAX(rt_pasivos_medios_de_pago_total_banco) AS rt_pasivos_medios_de_pago_total_banco,
    SUM(cartera_tarjetas_estudiantes) AS cartera_tarjetas_estudiantes,
    MAX(cartera_tarjetas_total_banco) AS cartera_tarjetas_total_banco,
    AAAAMM AS AAAAMM,
    clasificacion AS clasificacion
  
  FROM Join_251_inner AS in0
  
  GROUP BY 
    AAAAMM, clasificacion

),

AlteryxSelect_277 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    clasificacion AS clasificacion,
    rt_pasivos_medios_de_pago_total_banco AS rt_pasivos_medios_de_pago_total_banco_uyu
  
  FROM Summarize_273 AS in0

),

Join_278_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `clasificacion`)
  
  FROM AlteryxSelect_277 AS in0
  INNER JOIN AlteryxSelect_276 AS in1
     ON ((in0.clasificacion = in1.clasificacion) AND (in0.AAAAMM = in1.AAAAMM))

),

Formula_279_0 AS (

  SELECT 
    CAST((rt_pasivos_medios_de_pago_total_banco_uyu * peso_porcentual) AS DECIMAL (19, 6)) AS rt_pasivos_medios_de_pagos_estudiantes_uyu,
    *
  
  FROM Join_278_inner AS in0

),

aka_Server_UYDB_285 AS (

  SELECT AAAAMM,
  divisa,
  clasificacion,
  unicod,
  saldo_final_espana 
  FROM [POWERBI].[dbo].FDG_estanco_universidades where left(rubro_itaca,4) in ('A032','A042')

),

Summarize_289 AS (

  SELECT 
    SUM(saldo_final_espana) AS saldo_final_espana,
    AAAAMM AS AAAAMM,
    divisa AS divisa,
    clasificacion AS clasificacion,
    unicod AS unicod
  
  FROM aka_Server_UYDB_285 AS in0
  
  GROUP BY 
    AAAAMM, divisa, clasificacion, unicod

),

Summarize_290 AS (

  SELECT 
    SUM(saldo_final_espana) AS saldo_final_espana,
    AAAAMM AS AAAAMM,
    divisa AS divisa,
    clasificacion AS clasificacion
  
  FROM aka_Server_UYDB_285 AS in0
  
  GROUP BY 
    AAAAMM, divisa, clasificacion

),

Join_291_inner AS (

  SELECT 
    in1.saldo_final_espana AS saldo_final_total,
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `divisa`, `clasificacion`, `saldo_final_espana`)
  
  FROM Summarize_289 AS in0
  INNER JOIN Summarize_290 AS in1
     ON (
      ((in0.AAAAMM = in1.AAAAMM) AND (in0.divisa = in1.divisa))
      AND (in0.clasificacion = in1.clasificacion)
    )

),

Formula_293_0 AS (

  SELECT 
    CAST((saldo_final_espana / saldo_final_total) AS DECIMAL (19, 6)) AS peso_porcentual,
    *
  
  FROM Join_291_inner AS in0

),

AlteryxSelect_295 AS (

  SELECT * EXCEPT (`saldo_final_espana`, `saldo_final_total`)
  
  FROM Formula_293_0 AS in0

),

Formula_279_1 AS (

  SELECT 
    CAST((rt_pasivos_medios_de_pagos_estudiantes - rt_pasivos_medios_de_pagos_estudiantes_uyu) AS DECIMAL (19, 6)) AS rt_pasivos_medios_de_pagos_estudiantes_usd,
    *
  
  FROM Formula_279_0 AS in0

),

AlteryxSelect_280 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    clasificacion AS clasificacion,
    rt_pasivos_medios_de_pagos_estudiantes_uyu AS rt_pasivos_medios_de_pagos_estudiantes_uyu,
    rt_pasivos_medios_de_pagos_estudiantes_usd AS rt_pasivos_medios_de_pagos_estudiantes_usd,
    * EXCEPT (`rt_pasivos_medios_de_pagos_estudiantes`, 
    `rt_pasivos_medios_de_pago_total_banco_uyu`, 
    `peso_porcentual`, 
    `AAAAMM`, 
    `clasificacion`, 
    `rt_pasivos_medios_de_pagos_estudiantes_uyu`, 
    `rt_pasivos_medios_de_pagos_estudiantes_usd`)
  
  FROM Formula_279_1 AS in0

),

Join_294_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `clasificacion`)
  
  FROM AlteryxSelect_280 AS in0
  INNER JOIN AlteryxSelect_295 AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.clasificacion = in1.clasificacion))

),

Formula_297_0 AS (

  SELECT 
    CAST((
      CASE
        WHEN (UPPER(divisa) = UPPER('ME'))
          THEN (rt_pasivos_medios_de_pagos_estudiantes_usd * peso_porcentual)
        ELSE (rt_pasivos_medios_de_pagos_estudiantes_uyu * peso_porcentual)
      END
    ) AS DECIMAL (19, 6)) AS saldo_a_distribuir,
    CAST((
      CASE
        WHEN (UPPER(divisa) = UPPER('ME'))
          THEN rt_pasivos_medios_de_pagos_estudiantes_usd
        ELSE rt_pasivos_medios_de_pagos_estudiantes_uyu
      END
    ) AS DECIMAL (19, 6)) AS rt_pasivos_medios_de_pagos_estudiantes,
    *
  
  FROM Join_294_inner AS in0

),

AlteryxSelect_298 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    clasificacion AS clasificacion,
    divisa AS divisa,
    unicod AS unicod,
    rt_pasivos_medios_de_pagos_estudiantes AS rt_pasivos_medios_de_pagos_estudiantes,
    peso_porcentual AS peso_porcentual,
    saldo_a_distribuir AS saldo_resultado_transferencia_espana,
    * EXCEPT (`rt_pasivos_medios_de_pagos_estudiantes_uyu`, 
    `rt_pasivos_medios_de_pagos_estudiantes_usd`, 
    `AAAAMM`, 
    `clasificacion`, 
    `divisa`, 
    `unicod`, 
    `rt_pasivos_medios_de_pagos_estudiantes`, 
    `peso_porcentual`, 
    `saldo_a_distribuir`)
  
  FROM Formula_297_0 AS in0

)

SELECT *

FROM AlteryxSelect_298
