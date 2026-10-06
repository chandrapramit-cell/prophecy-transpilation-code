{{
  config({    
    "materialized": "ephemeral",
    "database": "main",
    "schema": "default"
  })
}}

WITH aka_Server_UYDB_4 AS (

  select [AAAAMM],
  	[idf_pers_ods],
  	[codigo_universitario],
  	es_funcionario 
  from [CORE].[dbo].PERSONAS_universo_25meses
  where  AAAAMM = Format(DATEADD(month, -1, GETDATE()),'yyyyMM');

)

SELECT *

FROM aka_Server_UYDB_4
