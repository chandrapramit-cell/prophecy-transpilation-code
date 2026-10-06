{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH aka_Server_UYDB_179 AS (

  SELECT AAAAMM,divisa,rubro_cuenta_contable,producto_gestion,idf_pers_ods,rubro_itaca_balance, SUM(saldo_resultado_transferencia_espana),SUM(saldo_resultado_contable_espana),sum(saldo_final_local)
  FROM [CORE].[dbo].[CDG_LDN_inventario_mes] 
  GROUP BY  AAAAMM,divisa,rubro_cuenta_contable,producto_gestion,idf_pers_ods,rubro_itaca_balance

),

AlteryxSelect_413 AS (

  SELECT 
    Alias_7 AS saldo_resultado_transferencia_espana,
    Alias_8 AS saldo_resultado_contable_espana,
    Alias_9 AS saldo_final_local,
    * EXCEPT (`Alias_7`, `Alias_8`, `Alias_9`)
  
  FROM aka_Server_UYDB_179 AS in0

)

SELECT *

FROM AlteryxSelect_413
