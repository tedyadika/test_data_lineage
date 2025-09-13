# In[1]:
# Notebook for creating ActivityFACT table


# In[2]:
# Parameter Cell
object_name = 'ActivityFACT'
instance_name = 'bebor_2'
bronze_source_environment = "PROD"
dp_environment = "TEST"
source_customer_id = 'CID001246'
source_facility_id = 'BE_0096'
dp_id = 6
data_product_type = 'SILVER'
load = 'INITIAL'


# In[3]:
from utility_data_product_DP_V2 import *


# In[4]:
instance_customer_facility_id = get_instance_customer_facility_id(dp_environment, 
                                                                  instance_name, 
                                                                  source_facility_id, 
                                                                  source_customer_id, 
                                                                  spark)['instance_customer_facility_id']

table_info = get_dp_table_info(dp_environment, instance_customer_facility_id, dp_id, object_name, spark)


# In[5]:
# Geting table info from config


# In[6]:
mdm_customer_id = table_info['CUSTOMER_ID']
mdm_facility_id = table_info['FACILITY_ID']


# In[7]:
tables_mapping = {
    'DLYTRN': ['DW_SKID_SHIPMENT', 'PRTNUM', 'ORDNUM', 'SHIP_ID', 'DW_SKID_ORD', 'SUPNUM', 'CLIENT_ID', 'WH_ID', 'FTPCOD', 'ORDNUM', 'USR_ID', 'CARCOD', 'REACOD', 'ASSET_TYP', 'TRNQTY', 'TRNDTE', 'LODNUM', 'TO_LODNUM', 'FR_ARECOD', 'TO_ARECOD', 'SUBNUM', 'TO_SUBNUM', 'DTLNUM', 'TO_DTLNUM', 'MOVREF', 'ADJ_REF1', 'DW_REFERENCE_DATE','DLYTRN_ID'], 
    'SHIPMENT_LINE': ['DW_SKID_SHIPMENT','SHIP_LINE_ID'],
    'ORD_LINE':['DW_SKID_ORD', 'ORDNUM', 'ORDLIN', 'ORDSLN'],
    'ActivityOperationDIM':['ActivityOperationSK','SKUCode'],
    'OrderDIM': ['OrderSK', 'OrderNumber'],
    'ShipmentDIM':['ShipmentSK', 'ShipmentNumber'],
    'SupplierDIM':['SupplierSK','SupplierNumber'],
    'CustomerDIM': ['CustomerSK', 'CustomerIdentifier'],
    'FacilityDIM': ['FacilitySK', 'FacilityIdentifier'],
    'ProductDIM': ['ProductSK', 'SKUCode', 'FootprintCode','Level0UOMCode'],
    'DateDIM': ['DateSK', 'FullDate'],    
    'UserDIM':['UserSK','UserIdentifier'],
    'WMSInstanceDIM': ['WMSInstanceSK', 'WMSInstance'],   
    'CarrierDIM': ['CarrierSK', 'CarrierCode'],
    'UnitOfMeasureDIM': ['UnitOfMeasureSK', 'UOMCode'],
    "OrderLineDIM": ["OrderLineSK", "OrderNumber", "OrderLineNumber","OrderSubLine"],
    'ShipmentLineDIM': ['ShipmentLineSK', 'ShipmentLineNumber'],
    'ReasonDIM':['ReasonSK','ReasonCode'],
    'AssetTypeDIM':['AssetTypeSK', 'AssetTypeCode']
}


# In[8]:
# Loading source tables 


# In[9]:
source_tables = get_source_tables_to_dict(bronze_source_environment, dp_environment, instance_customer_facility_id, table_info['SOURCE_TABLES'], dp_id, tables_mapping)

df_DLYTRN = source_tables['DLYTRN']
df_SHIPMENT_LINE = source_tables['SHIPMENT_LINE']
df_ORD_LINE= source_tables['ORD_LINE']
df_ActivityOperationDIM = source_tables['ActivityOperationDIM']
df_OrderDIM = source_tables['OrderDIM']
df_ShipmentDIM = source_tables['ShipmentDIM']
df_SupplierDIM = source_tables['SupplierDIM']
df_CustomerDIM = source_tables['CustomerDIM']
df_FacilityDIM = source_tables['FacilityDIM']
df_ProductDIM = source_tables['ProductDIM']
df_DateDIM = source_tables['DateDIM']
df_UserDIM = source_tables['UserDIM']
df_WMSInstanceDIM = source_tables['WMSInstanceDIM']
df_CarrierDIM = source_tables['CarrierDIM']
df_UnitOfMeasureDIM = source_tables['UnitOfMeasureDIM']
df_OrderLineDIM = source_tables['OrderLineDIM']
df_ShipmentLineDIM = source_tables['ShipmentLineDIM']
df_ReasonDIM = source_tables['ReasonDIM']
df_AssetTypeDIM = source_tables['AssetTypeDIM']


# In[10]:
# Joining and Transforming Data


# In[11]:
df_activityFact = df_DLYTRN\
                    .join(df_ActivityOperationDIM, 
                        df_ActivityOperationDIM['SKUCode'] == df_DLYTRN['PRTNUM'], 'left')\
                    .join(df_OrderDIM,
                        df_OrderDIM['OrderNumber'] == df_DLYTRN['ORDNUM'],'left')\
                    .join(df_ShipmentDIM,
                        df_ShipmentDIM['ShipmentNumber'] == df_DLYTRN['SHIP_ID'],'left')\
                    .join(df_SupplierDIM, 
                        (df_SupplierDIM['SupplierNumber'] == df_DLYTRN['SUPNUM']), 'left')\
                    .join(df_CustomerDIM, 
                        (df_CustomerDIM['CustomerIdentifier'] == mdm_customer_id) & (df_DLYTRN['CLIENT_ID'] == source_customer_id), 'left')\
                    .join(df_FacilityDIM.limit(1), 
                        (df_FacilityDIM['FacilityIdentifier'] == mdm_facility_id) & (df_DLYTRN['WH_ID'] == source_facility_id), 'left')\
                    .join(df_ProductDIM,
                        ((df_ProductDIM['SKUCode'] == df_DLYTRN['PRTNUM']) & ( df_ProductDIM['FootprintCode'] == df_DLYTRN['FTPCOD'])), 'left')\
                    .join(df_DateDIM, 
                        F.date_format(df_DateDIM['FullDate'].cast('date'), 'yyyyMMdd').cast('int') == df_DLYTRN['DW_REFERENCE_DATE'], 'left')\
                    .join(df_UserDIM,
                        (df_UserDIM['UserIdentifier'] == df_DLYTRN['USR_ID']), 'left')\
                    .join(df_WMSInstanceDIM,
                        df_WMSInstanceDIM['WMSInstance'] == instance_name, 'left')\
                    .join(df_CarrierDIM, 
                        df_CarrierDIM['CarrierCode'] == df_DLYTRN['CARCOD'], 'left')\
                    .join(df_UnitOfMeasureDIM,
                        df_UnitOfMeasureDIM['UOMCode'] == df_ProductDIM['Level0UOMCode'], 'left')\
                   .join(df_ReasonDIM,
                        df_ReasonDIM['ReasonCode'] == df_DLYTRN['REACOD'], 'left')\
                    .join(df_AssetTypeDIM,
                        df_AssetTypeDIM['AssetTypeCode'] == df_DLYTRN['ASSET_TYP'], 'left')\
                    .select(
                        df_ActivityOperationDIM['ActivityOperationSK'].cast("bigint"),
                        df_OrderDIM['OrderSK'].cast("bigint"),
                        df_ShipmentDIM['ShipmentSK'].cast("bigint"),
                        df_SupplierDIM['SupplierSK'].cast("bigint"),
                        df_CustomerDIM['CustomerSK'].cast("bigint"),
                        df_FacilityDIM['FacilitySK'].cast("bigint"),
                        df_ProductDIM['ProductSK'].cast("bigint"),
                        df_DLYTRN['FR_ARECOD'].alias('FromLocationSK').cast("bigint"),
                        df_DLYTRN['TO_ARECOD'].alias('ToLocationSK').cast("bigint"),
                        df_DateDIM['DateSK'].cast("bigint"),
                        df_WMSInstanceDIM['WMSInstanceSK'].cast("bigint"),
                        F.lit(None).cast('bigint').alias('TrailerSK'),
                        df_CarrierDIM['CarrierSK'].cast("bigint"),
                        df_UnitOfMeasureDIM['UnitOfMeasureSK'].cast("bigint"),
                        F.lit(None).cast('bigint').alias('InboundLineSK'),
                        F.lit(None).cast('bigint').alias('InboundSK'),
                        F.lit(None).cast('bigint').alias('OrderLineSK'),
                        F.lit(None).cast('bigint').alias('ShipmentLineSK'),
                        df_ReasonDIM['ReasonSK'].cast("bigint"),
                        df_AssetTypeDIM['AssetTypeSK'].cast("bigint"),
                        df_DLYTRN['DLYTRN_ID'].cast("string").alias('TransactionID'),
                        df_DLYTRN['TRNQTY'].cast("decimal(38,18)").alias('Quantity'),
                        df_DLYTRN['TRNDTE'].cast("string").alias('ActivityDate'),
                        df_DLYTRN['LODNUM'].cast("string").alias('FromLodNumber'),
                        df_DLYTRN['TO_LODNUM'].cast("string").alias('ToLodNumber'),
                        df_DLYTRN['SUBNUM'].cast("string").alias('FromSubNumber'),
                        df_DLYTRN['TO_SUBNUM'].cast("string").alias('ToSubNumber'),
                        df_DLYTRN['DTLNUM'].cast("string").alias('FromDtlNumber'),
                        df_DLYTRN['TO_DTLNUM'].cast("string").alias('ToDtlNumber'),
                        df_DLYTRN['MOVREF'].cast("string").alias('MoveReference'),
                        df_DLYTRN['ADJ_REF1'].cast("string").alias('AdjustmentReference'),
                        F.lit(F.current_timestamp()).cast("timestamp").alias("CreatedDate")
                    )
                    


# In[12]:
# Saving  Table


# In[13]:
save_data_product_table(df_activityFact, 
                        dp_environment,
                        object_name, 
                        dp_id,
                        instance_customer_facility_id,
                        add_instance_customer_facility_columns=False,
                        add_mdm_cols=False,
                        add_non_empty_row=False,
                        fill_dp_skids=True,
                        load=load,
                        spark=spark)
