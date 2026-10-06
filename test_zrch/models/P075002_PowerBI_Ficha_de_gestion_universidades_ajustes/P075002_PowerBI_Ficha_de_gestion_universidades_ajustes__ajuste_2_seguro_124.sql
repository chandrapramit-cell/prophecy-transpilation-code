{{
  config({    
    "materialized": "table",
    "alias": var('ajuste_2_seguro_124'),
    "database": var('db_name'),
    "schema": var('schema_name')
  })
}}

WITH AlteryxSelect_127 AS (

  SELECT *
  
  FROM {{ ref('P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_127')}}

),

Formula_321_0 AS (

  SELECT 
    CAST((
      CONCAT(
        '\\uyasalterix01\\Intercambio\\Control de Gestion\\Ficha de Gestion - Universidades\\Controles\\ajuste_2_seguros_', 
        (REGEXP_REPLACE((REGEXP_REPLACE((FORMAT_NUMBER(CAST(AAAAMM AS DOUBLE), 0)), ',', '__THS__')), '__THS__', '')), 
        '.xlsx|||Sheet1')
    ) AS string) AS file_name,
    *
  
  FROM AlteryxSelect_127 AS in0

),

AlteryxSelect_322 AS (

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
    file_name AS file_name
  
  FROM Formula_321_0 AS in0

)

SELECT 
  CAST(cantidad_total_clientes AS Double) AS cantidad_total_clientes,
  tipo_de_seguro,
  file_name,
  producto_gestion,
  CAST(clientes_por_unicod AS Double) AS clientes_por_unicod,
  porcentaje,
  codigo_universitario,
  divisa,
  saldo_resultado_contable_espana,
  importe_para_ajustar,
  AAAAMM

FROM AlteryxSelect_322
