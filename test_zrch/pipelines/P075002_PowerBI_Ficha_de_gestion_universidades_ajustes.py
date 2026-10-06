from prophecy_pipeline_sdk.graph import *
from prophecy_pipeline_sdk.properties import *
args = PipelineArgs(
    label = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes",
    version = 1,
    auto_layout = False,
    params = Parameters(workflow_name = "'P075002_PowerBI_Ficha_de_gestion_universidades_ajustes'")
)

with Pipeline(args) as pipeline:
    dynamicinput_136 = Process(
        name = "DynamicInput_136",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "XXXXXX", "textToReplaceField" : "ultimo_dia_del_mes"},
           {"textToReplace" : "xxx", "textToReplaceField" : "cod_cta_cont"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "SELECT DISTINCT FEC_DATA,IDF_PERS_ODS,IDF_CTO_ODS, COD_UNIV,COD_GESTOR\nFROM ADMMS0UY.MS0_FT_BLCE_RENT WHERE FEC_DATA='XXXXXX'\nAND SUBSTR(COD_CTA_CONT, 6, 3) IN (xxx) ",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_147 = Process(
        name = "DynamicInput_147",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "'AAAAAA'", "textToReplaceField" : "COD_SEGMENTO_GEST"},
           {"textToReplace" : "'CCCCCC'", "textToReplaceField" : "COD_CONTENIDO"},
           {"textToReplace" : "'RRRRRR'", "textToReplaceField" : "COD_PRODUCTO_GEST"},
           {"textToReplace" : "'XXXXXX'", "textToReplaceField" : "FEC_DATA"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "SELECT fec_data, COD_PRODUCTO_GEST,COD_DIVISA,COD_ITACA, SUBSTR(COD_cTA_CONT, 6, 3), COD_TIP_SDO_GESTION,sum((NVL(IMP_SDO_ML,0)+ NVL(IMP_SDO_INT_ML,0)+ NVL(IMP_SDO_INSOLV_ML,0)+ NVL(IMP_SDO_REAJUSTE_ML,0)))SUM_IMP_SDO_PUNT_ML, sum((NVL(IMP_SDO_MO,0)+ NVL(IMP_SDO_INT_MO,0)+ NVL(IMP_SDO_INSOLV_MO,0)+ NVL(IMP_SDO_REAJUSTE_MO,0)))SUM_IMP_SDO_PUNT_MO,  sum((NVL(IMP_SDO_MED_ML,0)+ NVL(IMP_SDO_MED_INT_ML,0)+ NVL(IMP_SDO_MED_INSOLV_ML,0)+ NVL(IMP_SDO_MED_REAJUSTE_ML,0))) SUM_IMP_SDO_MED_ML, sum((NVL(IMP_SDO_MED_MO,0)+ NVL(IMP_SDO_MED_INT_MO,0)+ NVL(IMP_SDO_MED_INSOLV_MO,0)+NVL(IMP_SDO_MED_REAJUSTE_MO,0)))\n SUM_IMP_SDO_MED_MO, CASE WHEN IND_FICTICIO='N' THEN sum((NVL(IMP_ING_ML,0)+ NVL(IMP_ING_PER_ML,0)+ NVL(IMP_ING_REAJ_ML,0)+ \n NVL(IMP_EGR_ML,0)+NVL(IMP_EGR_PER_ML,0)+NVL(IMP_EGR_REAJ_ML,0)+NVL(IMP_EFEC_ENC_ML,0)))ELSE 0 END SUM_RES_ML_REAL,CASE WHEN IND_FICTICIO='N' THEN sum((NVL(IMP_ING_MO,0)+NVL(IMP_ING_PER_MO,0)+NVL(IMP_ING_REAJ_MO,0)+NVL(IMP_EGR_MO,0)+NVL(IMP_EGR_PER_MO,0)+NVL(IMP_EGR_REAJ_MO,0) + NVL(IMP_EFEC_ENC_MO,0))) ELSE 0 END SUM_RES_MO_REAL,CASE WHEN IND_FICTICIO<>'N' THEN sum((NVL(IMP_ING_ML,0)+NVL(IMP_ING_PER_ML,0) +NVL(IMP_ING_REAJ_ML,0)+NVL(IMP_EGR_ML,0)+NVL(IMP_EGR_PER_ML,0)+NVL(IMP_EGR_REAJ_ML,0)+NVL(IMP_EFEC_ENC_ML,0)))\n  ELSE 0 END SUM_RES_ML_FICT,CASE WHEN IND_FICTICIO<>'N' THEN sum((NVL(IMP_ING_MO,0)+NVL(IMP_ING_PER_MO,0)+NVL(IMP_ING_REAJ_MO,0)\n  +NVL(IMP_EGR_MO,0)+NVL(IMP_EGR_PER_MO,0)+NVL(IMP_EGR_REAJ_MO,0)+NVL(IMP_EFEC_ENC_MO,0))) ELSE 0 END SUM_RES_MO_FICT fROM MS0_FT_BLCE_RENT WHERE FEC_DATA in ('XXXXXX') AND COD_PRODUCTO_GEST IN ('RRRRRR') AND COD_CONTENIDO in ('CCCCCC')\n AND COD_SEGMENTO_GEST IN ('AAAAAA')\n  group by fec_data, COD_PRODUCTO_GEST,COD_DIVISA, SUBSTR(COD_cTA_CONT, 6, 3), COD_TIP_SDO_GESTION, IND_FICTICIO,COD_ITACA",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_192 = Process(
        name = "DynamicInput_192",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "'XXXXXX'", "textToReplaceField" : "ultimo_dia_del_mes"},
           {"textToReplace" : "'AAA'", "textToReplaceField" : "cod_cta_cont"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "SELECT DISTINCT FEC_DATA,IDF_PERS_ODS, COD_UNIV, COD_SEGMENTO_GEST,COD_GESTOR\nFROM ADMMS0UY.MS0_FT_BLCE_RENT WHERE FEC_DATA in ('XXXXXX')\nAND SUBSTR(COD_CTA_CONT, 6, 6) IN ('AAA')",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_238 = Process(
        name = "DynamicInput_238",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "'bbbb'", "textToReplaceField" : "AAAAMM"},
           {"textToReplace" : "'aaaa'", "textToReplaceField" : "cod_cta_cont"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "SELECT A.COD_MES, A.COD_SEG, A.DSC_SEG, A.COD_SSG, A.DSC_SSG, COUNT(DISTINCT(A.idf_cto_ods)) \nFROM [RAW].[dbo].ods_DIF0_DT_INVNT_MES A WHERE A.COD_MES in ('bbbb') AND A.COD_RBR IN ('aaaa')                        \nand a.cod_pais='59'        \nGROUP BY A.COD_MES, A.COD_SEG, A.DSC_SEG, A.COD_SSG, A.DSC_SSG",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_399 = Process(
        name = "DynamicInput_399",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "20241231", "textToReplaceField" : "FEC_ULTIMO_DIA"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "SELECT *\n  FROM ms0_ft_aj_reg_total_mes where FEC_DATA=20241231",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_401 = Process(
        name = "DynamicInput_401",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "XXXXXX", "textToReplaceField" : "AAAAMM"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "select distinct idf_pers_ods, AAAAMM \nfrom [CORE].[dbo].PRODUCTOS_seguros_inventario_25meses where AAAAMM=XXXXXX",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_402 = Process(
        name = "DynamicInput_402",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "XXXXXX", "textToReplaceField" : "AAAAMM"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "SELECT idf_pers_ods, AAAAMM,codigo_destino,codigo_producto,codigo_subproducto,divisa_contrato \nFROM [CORE].[dbo].CONTRATOS_inventario_clientes_25meses WHERE AAAAMM=XXXXXX",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_403 = Process(
        name = "DynamicInput_403",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "XXXXXX", "textToReplaceField" : "AAAAMM"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "select AAAAMM, CUENTA \nfrom [RAW].[dbo].PAMPA_Movimientos_Extracto_MPDT012 where TIPOFAC=1545  and AAAAMM=XXXXXX",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    dynamicinput_404 = Process(
        name = "DynamicInput_404",
        properties = DynamicInput(
          xlsxFileIntegration = "databricks",
          replaceSpecificString = [{"textToReplace" : "XXXXXX", "textToReplaceField" : "AAAAMM"}],
          tableIntegration = "databricks",
          outputMode = "",
          tableConnector = "transpiled_connection",
          filePathColumnName = "FileName",
          passFieldsToOutput = [],
          fileType = "fileType_XLSX",
          sqlQuery = "select AAAAMM, IDENTCLI, CUENTA \nfrom [RAW].[dbo].PAMPA_Contratos_MPDT007 where AAAAMM>=XXXXXX",
          sheetNameColumnName = "Sheet Names",
          header = False,
          fileConnector = "transpiled_connection",
          readOptions = "modifySQLQuery",
          xlsxSheetColumn = "",
          xlsxFilePathColumn = ""
        ),
        is_custom_output_schema = True
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_127",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_127"),
        input_ports = ["in_0", "in_1", "in_2", "in_3", "in_4", "in_5", "in_6", "in_7", "in_8", "in_9", "in_10"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_132 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_132",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_132")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_135 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_135",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_135")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_177 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_177",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_177"),
        input_ports = ["in_0", "in_1", "in_2", "in_3", "in_4", "in_5"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_191 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_191",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_191"),
        input_ports = ["in_0", "in_1", "in_2"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_298 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_298",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_298"),
        input_ports = ["in_0", "in_1", "in_2"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_315 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_315",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_315"),
        input_ports = ["in_0", "in_1", "in_2", "in_3", "in_4"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_394 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_394",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_394")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_413 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_413",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_413"),
        input_ports = None
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_440 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_440",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AlteryxSelect_440")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__appendfields_134 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AppendFields_134",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AppendFields_134"),
        input_ports = ["in_0", "in_1", "in_2"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__appendfields_165 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AppendFields_165",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__AppendFields_165"),
        input_ports = ["in_0", "in_1", "in_2", "in_3"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__crosstab_241 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__CrossTab_241",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__CrossTab_241")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__filter_211 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Filter_211",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Filter_211")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__formula_199_0 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Formula_199_0",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Formula_199_0"),
        input_ports = ["in_0", "in_1", "in_2", "in_3", "in_4"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_206_inner = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Join_206_inner",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Join_206_inner"),
        input_ports = ["in_0", "in_1"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_236_inner = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Join_236_inner",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Join_236_inner"),
        input_ports = ["in_0", "in_1"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_398_inner = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Join_398_inner",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Join_398_inner"),
        input_ports = ["in_0", "in_1"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_181 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_181",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_181"),
        input_ports = ["in_0", "in_1", "in_2", "in_3", "in_4", "in_5", "in_6"]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_183 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_183",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_183")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_266 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_266",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__Summarize_266")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_1_rof_nu_54 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_1_rof_nu_54",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_1_rof_nu_54")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_2_seguro_124 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_2_seguro_124",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_2_seguro_124")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_3_tarjet_175 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_3_tarjet_175",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_3_tarjet_175")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_4_rt_mdp_299 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_4_rt_mdp_299",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__ajuste_4_rt_mdp_299")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_sbox_318 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_SBOX_318",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_SBOX_318")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_sbox_448 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_SBOX_448",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_SBOX_448")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_29 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_29",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_29"),
        input_ports = None
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_4 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_4",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_4"),
        input_ports = None
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_442 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_442",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_442")
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_55 = Process(
        name = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_55",
        properties = ModelTransform(modelName = "P075002_PowerBI_Ficha_de_gestion_universidades_ajustes__aka_Server_UYDB_55")
    )
    (
        dynamicinput_136._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_177._in(4),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_236_inner._in(1)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_132._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__appendfields_134._in(2),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__appendfields_165._in(3)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_315._in(2),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_2_seguro_124._in(0)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_177._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_315._in(1),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_3_tarjet_175._in(0)]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_398_inner >> dynamicinput_399
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_183._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(8),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(9),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__formula_199_0._in(1),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_177._in(1)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_29._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_191._in(2),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_132._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_398_inner._in(1)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_413._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_298._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_298._in(1)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_4._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(5),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(6),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(7),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(10),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_181._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__appendfields_134._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_394._in(0)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_298._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_315._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_4_rt_mdp_299._in(0)]
    )
    dynamicinput_238 >> p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_177._in(0)
    dynamicinput_399 >> p075002_powerbi_ficha_de_gestion_universidades_ajustes__formula_199_0._in(4)
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__crosstab_241 >> dynamicinput_238
    (
        dynamicinput_192._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__formula_199_0._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__filter_211._in(0)]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_191 >> dynamicinput_192
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_394._out(0)
        >> [dynamicinput_401._in(0), dynamicinput_402._in(0), dynamicinput_403._in(0), dynamicinput_404._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_398_inner._in(0)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_440._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_sbox_448._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_sbox_318._in(0)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_315._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_440._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_442._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__aka_server_uydb_55._in(0)]
    )
    dynamicinput_404 >> p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(4)
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__formula_199_0._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_315._in(4),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__ajuste_1_rof_nu_54._in(0)]
    )
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_181._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_315._in(3),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_183._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_191._in(1),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_298._in(2)]
    )
    dynamicinput_403 >> p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(3)
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__appendfields_134._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_177._in(3),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_135._in(0),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__crosstab_241._in(0)]
    )
    dynamicinput_402 >> p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(2)
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__appendfields_165 >> dynamicinput_147
    (
        p075002_powerbi_ficha_de_gestion_universidades_ajustes__filter_211._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__formula_199_0._in(3),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__join_206_inner._in(1)]
    )
    p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_135 >> dynamicinput_136
    dynamicinput_401 >> p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_127._in(1)
    (
        dynamicinput_147._out(0)
        >> [p075002_powerbi_ficha_de_gestion_universidades_ajustes__alteryxselect_177._in(5),
              p075002_powerbi_ficha_de_gestion_universidades_ajustes__summarize_266._in(0)]
    )
