{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH aka_Server_UYDB_29 AS (

  select distinct FEC_ULTIMO_DIA, max(FEC_DATA) 
  from [RAW].[dbo].ODS_he0_dt_ini_fin_habil_mes_prt where FEC_DATA>20241231 group by FEC_ULTIMO_DIA

)

SELECT *

FROM aka_Server_UYDB_29
