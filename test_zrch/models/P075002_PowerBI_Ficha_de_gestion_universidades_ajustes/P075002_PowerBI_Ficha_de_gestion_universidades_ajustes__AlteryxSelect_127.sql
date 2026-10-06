{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH DynamicInput_401 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_401') }}

),

Unique_100 AS (

  SELECT * 
  
  FROM DynamicInput_401 AS in0
  
  QUALIFY ROW_NUMBER() OVER (PARTITION BY idf_pers_ods, AAAAMM ORDER BY idf_pers_ods, AAAAMM) = 1

),

aka_Server_UYDB_4 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_4')}}

),

Join_58_inner AS (

  SELECT 
    in0.idf_pers_ods AS idf_pers_ods,
    in0.AAAAMM AS AAAAMM,
    in1.codigo_universitario AS codigo_universitario,
    in0.* EXCEPT (`idf_pers_ods`, `AAAAMM`),
    in1.* EXCEPT (`codigo_universitario`, `AAAAMM`, `idf_pers_ods`, `es_funcionario`)
  
  FROM Unique_100 AS in0
  INNER JOIN aka_Server_UYDB_4 AS in1
     ON ((in0.idf_pers_ods = in1.idf_pers_ods) AND (in0.AAAAMM = in1.AAAAMM))

),

Formula_77_to_Formula_97_0 AS (

  SELECT 
    CAST('open market' AS string) AS tipo_seguro,
    CAST(1 AS INTEGER) AS valor,
    *
  
  FROM Join_58_inner AS in0

),

DynamicInput_402 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_402') }}

),

Unique_101 AS (

  SELECT * 
  
  FROM DynamicInput_402 AS in0
  
  QUALIFY ROW_NUMBER() OVER (PARTITION BY idf_pers_ods, AAAAMM, codigo_destino, codigo_producto, codigo_subproducto, divisa_contrato ORDER BY idf_pers_ods, AAAAMM, codigo_destino, codigo_producto, codigo_subproducto, divisa_contrato) = 1

),

Join_68_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`idf_pers_ods`, `AAAAMM`)
  
  FROM aka_Server_UYDB_4 AS in0
  INNER JOIN Unique_101 AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.idf_pers_ods = in1.idf_pers_ods))

),

aka_Server_UYDB_63 AS (

  SELECT codigo_producto,codigo_subproducto,divisa,codigo_destino 
  FROM [DATA].[dbo].CODIGUERA_productos_comerciales where prima_seguro>0

),

Join_71_inner AS (

  SELECT 
    in0.* EXCEPT (`es_funcionario`, `codigo_destino`, `codigo_producto`, `codigo_subproducto`, `divisa_contrato`),
    in1.* EXCEPT (`codigo_producto`, `codigo_subproducto`, `divisa`, `codigo_destino`)
  
  FROM Join_68_inner AS in0
  INNER JOIN aka_Server_UYDB_63 AS in1
     ON (
      (
        ((in0.codigo_destino = in1.codigo_destino) AND (in0.codigo_subproducto = in1.codigo_subproducto))
        AND (in0.codigo_producto = in1.codigo_producto)
      )
      AND (in0.divisa_contrato = in1.divisa)
    )

),

Formula_74_0 AS (

  SELECT 
    CAST('related' AS string) AS tipo_seguro,
    CAST(1 AS INTEGER) AS valor,
    *
  
  FROM Join_71_inner AS in0

),

DynamicInput_404 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_404') }}

),

Unique_103 AS (

  SELECT * 
  
  FROM DynamicInput_404 AS in0
  
  QUALIFY ROW_NUMBER() OVER (PARTITION BY AAAAMM, IDENTCLI, CUENTA ORDER BY AAAAMM, IDENTCLI, CUENTA) = 1

),

DynamicInput_403 AS (

  SELECT *
  
  FROM {{ prophecy_tmp_source('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes', 'DynamicInput_403') }}

),

Unique_102 AS (

  SELECT * 
  
  FROM DynamicInput_403 AS in0
  
  QUALIFY ROW_NUMBER() OVER (PARTITION BY AAAAMM, CUENTA ORDER BY AAAAMM, CUENTA) = 1

),

Join_82_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `CUENTA`)
  
  FROM Unique_102 AS in0
  INNER JOIN Unique_103 AS in1
     ON ((in0.AAAAMM = in1.AAAAMM) AND (in0.CUENTA = in1.CUENTA))

),

Formula_84_0 AS (

  SELECT 
    CAST((
      REGEXP_REPLACE(
        (
          REGEXP_REPLACE(
            (
              FORMAT_NUMBER(
                CAST((
                  1.0137E12
                  + (
                      coalesce(
                        TRY_CAST((REGEXP_EXTRACT((REGEXP_REPLACE(IDENTCLI, '[ ,\\x27]', '')), '^[0-9]*\\.?[0-9]+', 0)) AS DOUBLE), 
                        0)
                    )
                ) AS DOUBLE), 
                0)
            ), 
            ',', 
            '__THS__')
        ), 
        '__THS__', 
        '')
    ) AS string) AS idf_pers_ods,
    *
  
  FROM Join_82_inner AS in0

),

Join_86_inner AS (

  SELECT 
    in0.* EXCEPT (`es_funcionario`),
    in1.* EXCEPT (`AAAAMM`, `CUENTA`, `IDENTCLI`, `idf_pers_ods`)
  
  FROM aka_Server_UYDB_4 AS in0
  INNER JOIN Formula_84_0 AS in1
     ON ((in0.idf_pers_ods = in1.idf_pers_ods) AND (in0.AAAAMM = in1.AAAAMM))

),

Unique_104 AS (

  SELECT * 
  
  FROM Join_86_inner AS in0
  
  QUALIFY ROW_NUMBER() OVER (PARTITION BY AAAAMM, idf_pers_ods, codigo_universitario ORDER BY AAAAMM, idf_pers_ods, codigo_universitario) = 1

),

Formula_87_0 AS (

  SELECT 
    CAST('related' AS string) AS tipo_seguro,
    CAST(1 AS INTEGER) AS valor,
    *
  
  FROM Unique_104 AS in0

),

Union_95 AS (

  {{
    prophecy_basics.UnionByName(
      ['Formula_77_to_Formula_97_0', 'Formula_74_0', 'Formula_87_0'], 
      [
        '[{"name": "tipo_seguro", "dataType": "String"}, {"name": "valor", "dataType": "Integer"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}]', 
        '[{"name": "tipo_seguro", "dataType": "String"}, {"name": "valor", "dataType": "Integer"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}]', 
        '[{"name": "tipo_seguro", "dataType": "String"}, {"name": "valor", "dataType": "Integer"}, {"name": "AAAAMM", "dataType": "String"}, {"name": "idf_pers_ods", "dataType": "String"}, {"name": "codigo_universitario", "dataType": "String"}]'
      ], 
      'allowMissingColumns'
    )
  }}

),

Join_218_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`, `idf_pers_ods`, `codigo_universitario`)
  
  FROM Union_95 AS in0
  INNER JOIN aka_Server_UYDB_4 AS in1
     ON ((in0.idf_pers_ods = in1.idf_pers_ods) AND (in0.AAAAMM = in1.AAAAMM))

),

CrossTab_98_sanitize_0 AS (

  SELECT 
    (REGEXP_REPLACE(tipo_seguro, '[\\s!@#$%^&*(),.?":{}|<>\\[\\]=;/\\-+]', '_')) AS tipo_seguro,
    * EXCEPT (`tipo_seguro`)
  
  FROM Join_218_inner AS in0

),

CrossTab_98 AS (

  SELECT *
  
  FROM (
    SELECT 
      idf_pers_ods,
      AAAAMM,
      codigo_universitario,
      es_funcionario,
      tipo_seguro,
      VALOR
    
    FROM CrossTab_98_sanitize_0 AS in0
  )
  PIVOT (
    SUM(VALOR) AS Sum
    FOR tipo_seguro
    IN (
      'related', 'open_market'
    )
  )

),

MultiFieldFormula_105 AS (

  {{
    prophecy_basics.MultiColumnEdit(
      ['CrossTab_98'], 
      "CASE WHEN CAST(isnull(column_value) AS BOOLEAN) THEN 0 ELSE column_value END", 
      ['idf_pers_ods', 'AAAAMM', 'codigo_universitario', 'es_funcionario', 'related', 'open_market'], 
      ['open_market', 'related'], 
      false, 
      'Suffix', 
      ''
    )
  }}

),

Filter_107 AS (

  SELECT * 
  
  FROM MultiFieldFormula_105 AS in0
  
  WHERE (
          NOT(
            related = 0)
        )

),

Filter_223 AS (

  SELECT * 
  
  FROM Filter_107 AS in0
  
  WHERE (NOT CAST(es_funcionario AS BOOLEAN))

),

Summarize_108 AS (

  SELECT 
    COUNT(
      (
        CASE
          WHEN ((idf_pers_ods IS NULL) OR (CAST(idf_pers_ods AS string) = ''))
            THEN NULL
          ELSE 1
        END
      )) AS `cantidad total clientes realted `,
    AAAAMM AS AAAAMM
  
  FROM Filter_107 AS in0
  
  GROUP BY AAAAMM

),

Summarize_183 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_183')}}

),

Join_217_inner AS (

  SELECT 
    in0.* EXCEPT (`unicod`),
    in1.*
  
  FROM Summarize_183 AS in0
  INNER JOIN Filter_223 AS in1
     ON (in0.unicod = in1.codigo_universitario)

),

Summarize_111 AS (

  SELECT 
    COUNT(DISTINCT idf_pers_ods) AS `cantidad clientes related`,
    AAAAMM AS AAAAMM,
    codigo_universitario AS codigo_universitario
  
  FROM Join_217_inner AS in0
  
  GROUP BY 
    AAAAMM, codigo_universitario

),

Join_113_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Summarize_111 AS in0
  INNER JOIN Summarize_108 AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

Formula_120_0 AS (

  SELECT 
    CAST((`cantidad clientes related` / `cantidad total clientes realted `) AS DECIMAL (19, 6)) AS porcentaje,
    *
  
  FROM Join_113_inner AS in0

),

AlteryxSelect_413 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_413')}}

),

Filter_410 AS (

  SELECT * 
  
  FROM AlteryxSelect_413 AS in0
  
  WHERE (
          (CAST((SUBSTRING(producto_gestion, 1, 5)) AS string) = 'M0133')
          OR (CAST((SUBSTRING(producto_gestion, 1, 5)) AS string) = 'M0134')
        )

),

Summarize_415 AS (

  SELECT 
    SUM(saldo_resultado_contable_espana) AS saldo_resultado_contable_espana,
    AAAAMM AS AAAAMM,
    divisa AS divisa,
    producto_gestion AS producto_gestion
  
  FROM Filter_410 AS in0
  
  GROUP BY 
    AAAAMM, divisa, producto_gestion

),

Filter_106 AS (

  SELECT * 
  
  FROM MultiFieldFormula_105 AS in0
  
  WHERE (
          NOT(
            open_market = 0)
        )

),

Summarize_110 AS (

  SELECT 
    COUNT(
      (
        CASE
          WHEN ((idf_pers_ods IS NULL) OR (CAST(idf_pers_ods AS string) = ''))
            THEN NULL
          ELSE 1
        END
      )) AS `Cantidad total open market`,
    AAAAMM AS AAAAMM
  
  FROM Filter_106 AS in0
  
  GROUP BY AAAAMM

),

AlteryxSelect_114 AS (

  SELECT 
    saldo_resultado_contable_espana AS importe_para_ajustar,
    * EXCEPT (`saldo_resultado_contable_espana`)
  
  FROM Summarize_415 AS in0

),

Filter_116 AS (

  SELECT * 
  
  FROM AlteryxSelect_114 AS in0
  
  WHERE (UPPER(producto_gestion) = UPPER('M0133'))

),

Join_117_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Formula_120_0 AS in0
  INNER JOIN Filter_116 AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

AlteryxSelect_126 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    codigo_universitario AS codigo_universitario,
    `cantidad clientes related` AS clientes_por_unicod,
    porcentaje AS porcentaje,
    divisa AS divisa,
    producto_gestion AS producto_gestion,
    importe_para_ajustar AS importe_para_ajustar,
    `cantidad total clientes realted ` AS cantidad_total_clientes,
    * EXCEPT (`AAAAMM`, 
    `codigo_universitario`, 
    `porcentaje`, 
    `divisa`, 
    `producto_gestion`, 
    `importe_para_ajustar`, 
    `cantidad clientes related`, 
    `cantidad total clientes realted `)
  
  FROM Join_117_inner AS in0

),

Formula_121_0 AS (

  SELECT 
    CAST((importe_para_ajustar * porcentaje) AS DOUBLE) AS saldo_resultado_contable_espana,
    CAST('related' AS string) AS tipo_de_seguro,
    *
  
  FROM AlteryxSelect_126 AS in0

),

Union_123_reformat_0 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    cantidad_total_clientes AS cantidad_total_clientes,
    clientes_por_unicod AS clientes_por_unicod,
    codigo_universitario AS codigo_universitario,
    divisa AS divisa,
    importe_para_ajustar AS importe_para_ajustar,
    porcentaje AS porcentaje,
    producto_gestion AS producto_gestion,
    CAST(saldo_resultado_contable_espana AS DOUBLE) AS saldo_resultado_contable_espana,
    tipo_de_seguro AS tipo_de_seguro
  
  FROM Formula_121_0 AS in0

),

Filter_222 AS (

  SELECT * 
  
  FROM Filter_106 AS in0
  
  WHERE (NOT CAST(es_funcionario AS BOOLEAN))

),

Join_216_inner AS (

  SELECT 
    in0.* EXCEPT (`unicod`),
    in1.*
  
  FROM Summarize_183 AS in0
  INNER JOIN Filter_222 AS in1
     ON (in0.unicod = in1.codigo_universitario)

),

Summarize_99 AS (

  SELECT 
    COUNT(DISTINCT idf_pers_ods) AS `cantidad de clientes open market`,
    AAAAMM AS AAAAMM,
    codigo_universitario AS codigo_universitario
  
  FROM Join_216_inner AS in0
  
  GROUP BY 
    AAAAMM, codigo_universitario

),

Join_112_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Summarize_99 AS in0
  INNER JOIN Summarize_110 AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

Formula_119_0 AS (

  SELECT 
    CAST((`cantidad de clientes open market` / `Cantidad total open market`) AS DECIMAL (19, 6)) AS porcentaje,
    *
  
  FROM Join_112_inner AS in0

),

Filter_116_reject AS (

  SELECT * 
  
  FROM AlteryxSelect_114 AS in0
  
  WHERE (
          (
            NOT(
              UPPER(producto_gestion) = UPPER('M0133'))
          )
          OR ((UPPER(producto_gestion) = UPPER('M0133')) IS NULL)
        )

),

Join_118_inner AS (

  SELECT 
    in0.*,
    in1.* EXCEPT (`AAAAMM`)
  
  FROM Formula_119_0 AS in0
  INNER JOIN Filter_116_reject AS in1
     ON (in0.AAAAMM = in1.AAAAMM)

),

AlteryxSelect_125 AS (

  SELECT 
    `cantidad de clientes open market` AS clientes_por_unicod,
    `Cantidad total open market` AS cantidad_total_clientes,
    * EXCEPT (`cantidad de clientes open market`, `Cantidad total open market`)
  
  FROM Join_118_inner AS in0

),

Formula_122_0 AS (

  SELECT 
    CAST((importe_para_ajustar * porcentaje) AS DECIMAL (24, 6)) AS saldo_resultado_contable_espana,
    CAST('open market' AS string) AS tipo_de_seguro,
    *
  
  FROM AlteryxSelect_125 AS in0

),

Union_123_reformat_1 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    cantidad_total_clientes AS cantidad_total_clientes,
    clientes_por_unicod AS clientes_por_unicod,
    codigo_universitario AS codigo_universitario,
    divisa AS divisa,
    importe_para_ajustar AS importe_para_ajustar,
    porcentaje AS porcentaje,
    producto_gestion AS producto_gestion,
    CAST(saldo_resultado_contable_espana AS DOUBLE) AS saldo_resultado_contable_espana,
    tipo_de_seguro AS tipo_de_seguro
  
  FROM Formula_122_0 AS in0

),

Union_123 AS (

  {{
    prophecy_basics.UnionByName(
      ['Union_123_reformat_1', 'Union_123_reformat_0'], 
      [
        '[{"name": "AAAAMM", "dataType": "String"}, {"name": "cantidad_total_clientes", "dataType": "Bigint"}, {"name": "clientes_por_unicod", "dataType": "Bigint"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "divisa", "dataType": "String"}, {"name": "importe_para_ajustar", "dataType": "Double"}, {"name": "porcentaje", "dataType": "Decimal(19, 6)"}, {"name": "producto_gestion", "dataType": "String"}, {"name": "saldo_resultado_contable_espana", "dataType": "Double"}, {"name": "tipo_de_seguro", "dataType": "String"}]', 
        '[{"name": "AAAAMM", "dataType": "String"}, {"name": "cantidad_total_clientes", "dataType": "Bigint"}, {"name": "clientes_por_unicod", "dataType": "Bigint"}, {"name": "codigo_universitario", "dataType": "String"}, {"name": "divisa", "dataType": "String"}, {"name": "importe_para_ajustar", "dataType": "Double"}, {"name": "porcentaje", "dataType": "Decimal(19, 6)"}, {"name": "producto_gestion", "dataType": "String"}, {"name": "saldo_resultado_contable_espana", "dataType": "Double"}, {"name": "tipo_de_seguro", "dataType": "String"}]'
      ], 
      'allowMissingColumns'
    )
  }}

),

AlteryxSelect_127 AS (

  SELECT 
    AAAAMM AS AAAAMM,
    codigo_universitario AS codigo_universitario,
    divisa AS divisa,
    producto_gestion AS producto_gestion,
    tipo_de_seguro AS tipo_de_seguro,
    clientes_por_unicod AS clientes_por_unicod,
    cantidad_total_clientes AS cantidad_total_clientes,
    porcentaje AS porcentaje,
    importe_para_ajustar AS importe_para_ajustar,
    saldo_resultado_contable_espana AS saldo_resultado_contable_espana,
    * EXCEPT (`AAAAMM`, 
    `codigo_universitario`, 
    `divisa`, 
    `producto_gestion`, 
    `tipo_de_seguro`, 
    `clientes_por_unicod`, 
    `cantidad_total_clientes`, 
    `porcentaje`, 
    `importe_para_ajustar`, 
    `saldo_resultado_contable_espana`)
  
  FROM Union_123 AS in0

)

SELECT *

FROM AlteryxSelect_127
