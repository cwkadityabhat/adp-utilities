import sys
import os
import json
import logging
import time
import datetime
import boto3

from awsglue.utils import getResolvedOptions
from pyspark.sql.functions import col,lit,when,round,concat_ws,trim
from pyspark.sql.types import StructField,StructType,StringType,LongType,DoubleType,IntegerType
from amorphicutils.pyspark.read import Read,DwhRead
from amorphicutils.pyspark.write import Write
from amorphicutils.pyspark.infra.gluespark import GlueSpark
# from amorphicutils.amorphiclogging import Log4j

# LOGGER = Log4j(spark)
# LOGGER.set_level('INFO')

logging.basicConfig(level='INFO')
LOGGER = logging.getLogger()
LOGGER.setLevel(logging.INFO)
EPOCH = str(int(time.time()))
LOADTIME = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")

glue_spark = GlueSpark()
glue_context = glue_spark.get_glue_context()
spark = glue_spark.get_spark()
spark.conf.set("spark.sql.parquet.int96RebaseModeInRead","CORRECTED")

def str_to_bool(s):
    """
    Convert to bool if string boolean value.
    """
    if isinstance(s, bool):
        return s
    if isinstance(s, str):
        return s.lower() in ['true', '1', 't', 'y', 'yes']
    return bool(s)

def convert_blank_to_null(df):
    """
    Replace blank values with NULL

    """
    for column in df.columns:
        if df.schema[column].dataType == StringType():
            df = df.withColumn(column, when(trim(col(column)) == "", None).otherwise(col(column)))
    return df

def read_redshift_dataset(reader_class,r_domain,r_dataset,**kwargs):
    """
    Read Redshift Table.
    """
    LOGGER.info("In read_redshift_dataset, Reading Table :  %s.%s",r_domain,r_dataset)
    response = reader_class.read_from_redshift(glue_context, r_domain, r_dataset)
    if response['exitcode'] == 1:
        error_msg = response['message']
        LOGGER.error(error_msg)
        sys.exit(error_msg)
    else:
        df = response['data'].toDF()

    return df

def read_from_jdbc(properties,db_table_name):
    LOGGER.info("In read_from_jdbc")
    return spark.read.format("jdbc").option("url",properties['url'])\
            .option("dbtable", db_table_name)\
            .option("user",properties['user'])\
            .option("password",properties['password'])\
            .option("driver",properties['driver'])\
			.option("fetchsize",properties['fetchsize'])\
            .option("numPartitions","10")\
            .load()

def read_from_jdbc_conn(properties,db_table_name) :
    """
    Glue Option
    """
    LOGGER.info("In read_from_jdbc_conn")

    conn_properties = {
    "url": properties['url'],
    "dbtable": db_table_name,
    "user": properties['user'],
    "password": properties['password'],
    "customJdbcDriverS3Path": properties['jars'],
    "customJdbcDriverClassName": properties['driver']
	}
	
    df = glue_context.create_dynamic_frame.from_options(connection_type="oracle",
                                                            connection_options=conn_properties)
    return df.toDF()

def read_s3_dataset(reader_class,r_domain,r_dataset,in_format='csv',delimiter=',',header=True,**kwargs):
    LOGGER.info("In read_csv_dataset, Reading Dataset :  %s.%s",r_domain,r_dataset)
    if in_format == 'excel' :
        response = reader_class.read_excel(r_domain,r_dataset, header=header,**kwargs)
    elif in_format == 'csv':
        response = reader_class.read_csv_data(r_domain,r_dataset,\
                                             delimiter=delimiter ,header=header,**kwargs)
    elif in_format == 'parquet':
        response = reader_class.read_parquet(r_domain,r_dataset,\
                                             delimiter=delimiter ,header=header,**kwargs)
    else :
        raise ValueError(f"Unsupported input format: {in_format}")

    # print(response)
    if response['exitcode'] == 0:
        LOGGER.info("Successfully Read Data")
        df_data = response['data']
        return df_data
    else:
        raise Exception("Error while reading data from {} .ERROR:{}".format(r_dataset,response['message']))

def read_dataset(data_store_type, *args, **kwargs):
    if data_store_type == 's3':
        return read_s3_dataset(*args, **kwargs)
    elif data_store_type == 'redshift':
        return read_redshift_dataset(*args, **kwargs)
    # elif data_store_type == 'jdbc':
    #     return read_from_jdbc(*args, **kwargs)
    else:
        raise ValueError(f"Unsupported data store type: {data_store_type}")
    
def write_dataset(amorphic_writer,dataframe,domain,dataset,
				  header=True,batch_user='svcprodadapt',full_reload=False, **kwargs):
    """Function to write data into ADaPt dataset"""
    LOGGER.info("In write_dataset")

    response = amorphic_writer.write_csv_data(dataframe.repartition(1), domain,
                                                    dataset,user=batch_user,header=header,
                                                    full_reload=full_reload,  **kwargs)
    if response['exitcode'] == 0:
        print("Successfully wrote data to {}.{} dataset ....".format(domain,dataset))
    else:
        raise Exception("Error writing data to {}.{} dataset .ERROR:{}"\
                        .format(domain,dataset,response['message']))


def data_comp(amorphic_writer,df_base,df_cmp,join_keys,comp_configuration):
    """
    param amorphic_writer : Amorphic Writer Class
    param df_base : Base dataframe 
    param df_cmp : Compare dataframe, Data to compare against
    param join_keys : comma separated Primary/composite keys 
    param comp_configuration : Dict of Configuration
                                mismatch_sample : 
                                No of sample mismatches to write from the total. Default -1 (All mismatch)
                                empty_as_null :
                                Avoids NULL VS Blank by converting blank to null. Default True
                                comp_set :
                                Compare whole data or matching rows only. Default 'FULL'
    
    """

    LOGGER.info("In data_comp")
    id=int(datetime.datetime.now().strftime("%Y%m%d%H%M%S"))

    mismatch_sample = int(comp_configuration['mismatch_sample']) if 'mismatch_sample' in comp_configuration else -1
    empty_as_null = str_to_bool(comp_configuration['empty_as_null']) if 'empty_as_null' in comp_configuration else True
    comp_set = comp_configuration['comp_set'].strip().lower() if 'comp_set' in comp_configuration else 'FULL'
    join_type = 'INNER' if comp_set == 'matching-only' else 'FULL OUTER'

    df_base = df_base.toDF(*[c.lower() for c in df_base.columns])
    df_cmp = df_cmp.toDF(*[c.lower() for c in df_cmp.columns])

    # Ignore Blanks Vs NULL comparision
    if empty_as_null:
        df_base = convert_blank_to_null(df_base)
        df_cmp = convert_blank_to_null(df_cmp)

    common_cols=list(set(df_base.columns).intersection(set(df_cmp.columns)))
    

    df_cmp=df_cmp.select(common_cols)
    df_base=df_base.select(common_cols)
    
    col_cmp=set(df_cmp.columns)
    col_base=set(df_base.columns)
    col_cmp_only=list(col_cmp.difference(col_base))
    col_base_only=list(col_base.difference(col_cmp))
    print(f"Columns not in Base: {col_cmp_only}")
    print(f"Columns not in Cmp: {col_base_only}")


    for c in df_base.columns:
        df_base =df_base.withColumnRenamed(c,c+'_base')
    for c in df_cmp.columns:
        df_cmp =df_cmp.withColumnRenamed(c,c+'_cmp')

    df_cmp.createOrReplaceTempView('cmp')
    df_base.createOrReplaceTempView('base')

    count_base=df_base.count()
    count_cmp=df_cmp.count()
    print("Base count",count_base)
    print("Cmp count",count_cmp)
    print("Difference between Base and Cmp count", count_cmp-count_base)

    # Prepare join conditions
    base_keys = [i.lower() for i in join_keys['base_pk']]
    cmp_keys = [i.lower() for i in join_keys['cmp_pk']]
    if len(base_keys) != len(cmp_keys):
        raise ValueError("The number of keys in 'base' and 'cmp' must be the same.")

    if len(base_keys)==1 and len(cmp_keys)==1:
        join_condn = f' ON a.{base_keys[0]}_base=b.{cmp_keys[0]}_cmp '
    else :
        join_condn = f' ON a.{base_keys[0]}_base=b.{cmp_keys[0]}_cmp ' + \
            ''.join([f' AND a.{base_keys[i]}_base = b.{cmp_keys[i]}_cmp ' for i in range(1,len(base_keys)) ])

    # Create master table
    cols=['id','base_table','comp_table','base_unique_keys','comp_unique_keys','missing_base_cols','missing_comp_cols','base_rec_count','comp_rec_count']
    col_vals=[id,'base','cmp',str(base_keys),str(cmp_keys),col_cmp_only,col_base_only,count_base,count_cmp]
    schema = StructType([
            StructField('id',LongType(), True),
            StructField('base_table',StringType(), True),
            StructField('comp_table',StringType(), True),
            StructField('base_unique_keys',StringType(), True),
            StructField('comp_unique_keys',StringType(), True),
            StructField('missing_base_cols',StringType(), True),
            StructField('missing_comp_cols',StringType(), True),
            StructField('base_rec_count',StringType(), True),
            StructField('comp_rec_count',StringType(), True)
            ])
    df_comp_master = spark.createDataFrame([dict(zip(cols,col_vals))],schema)

    query=f"SELECT a.*, b.* FROM base a {join_type} JOIN cmp b {join_condn}"    
    LOGGER.info("In data_comp, Spark Query : %s",query)
    print(query)
    df=spark.sql(query)
    df.cache()

    count_merged = df.count()

    for c in common_cols:
        df=df.withColumn(c+'_mismatch',when(col(c+'_base').eqNullSafe(col(c+'_cmp')),lit(0)).otherwise(lit(1)))

    cols=['id','ColName','MisMatchCount','Total','Percentage']
    schema= StructType([
            StructField('id',LongType(), True),
            StructField('ColName',StringType(), True),
            StructField('MisMatchCount',IntegerType(), True),
            StructField('Total',IntegerType(), True),
            StructField('Percentage',DoubleType(), True)
            ])
    df_comp=spark.createDataFrame([],schema)

    ########### Mismatch Counts Capture #################
    LOGGER.info("Capturing mismatch counts")

    for c in common_cols:
        df1=df.select(c+'_mismatch').filter(col(c+'_mismatch')==1).describe().filter(col('summary')=='count')\
                .withColumnRenamed(c+'_mismatch','MisMatchCount')\
                .withColumn('ColName',lit(c))\
                .withColumn('id',lit(id))\
                .withColumn('Total',lit(count_merged))\
                .withColumn('Percentage',round(col('MisMatchCount')/lit(count_merged) *100,2))\
                .select(*cols)
    
        df_comp=df_comp.union(df1)

    df_comp = df_comp.orderBy(col('MisMatchCount').desc())
    df_comp.show()
    # Write to Dataset
    write_dataset(amorphic_writer,df_comp,'domain_name','mismatch_row_summary'
				,upload_date=EPOCH)


    ########### Mismatch Records Capture #################
    LOGGER.info("Capturing mismatched records")

    cols=['id','unique_keys','ColumnName','base','cmp']
    
    # schema = eval(f"""StructType([StructField('id',LongType(), True),{''.join([f"StructField('{i}',StringType(), True), " for i in base_keys])} StructField('ColumnName',StringType(), True),StructField('base',StringType(), True),StructField('cmp',StringType(), True)])""")
    schema = StructType([StructField('id',LongType(), True), StructField('unique_keys',StringType(), True), StructField('ColumnName',StringType(), True),StructField('base',StringType(), True),StructField('cmp',StringType(), True)])
    df_comp_mismatch=spark.createDataFrame([],schema)
    
    
    p_keys = ','.join([f'{k}_base as {k}' for k in base_keys])
    concat_col_exprs = [col(c) for c in base_keys]

    for c in common_cols:
        df2 = df.selectExpr(p_keys,f'{c}_base as base',f'{c}_cmp as cmp',c+'_mismatch')\
            .filter(col(c+'_mismatch')==1)\
            .withColumn('id',lit(id))\
            .withColumn('unique_keys',concat_ws('@@',*concat_col_exprs))\
            .withColumn('ColumnName',lit(c))\
            .select(*cols)
        if mismatch_sample > 0 :
            df2 = df2.limit(mismatch_sample) #Avoids writing huge number of mismatch records

        df_comp_mismatch=df_comp_mismatch.union(df2)

    df_comp_mismatch = df_comp_mismatch.orderBy(col('ColumnName'))
    df_comp_mismatch.show()
    

    # Write to Dataset
    write_dataset(amorphic_writer,df_comp_mismatch,'domain_name','mismatch_col_summary'
				,upload_date=EPOCH)
    return df_comp_master
    

def main():
    LOGGER.info("In main")

    
    ################################## Reading Input Configurations ####################################
    ssm = boto3.client('ssm', region_name='eu-west-1')

    LOGGER.info("In main, Reading Input Configurations")

    args = getResolvedOptions(sys.argv,['TempDir','extra_jars','base_data','comp_data','comp_config'])

    ###############################################################################################################

    lz_bucket = ssm.get_parameter(Name='SYSTEM.S3BUCKET.LZ',WithDecryption=False)['Parameter']['Value']
    dlz_bucket = ssm.get_parameter(Name='SYSTEM.S3BUCKET.DLZ',WithDecryption=False)['Parameter']['Value']
    dwh_host = ssm.get_parameter(Name='SYSTEM.DWH.HOST',WithDecryption=False)['Parameter']['Value']
    dwh_user = ssm.get_parameter(Name='adapt-dwh-username',WithDecryption=True)['Parameter']['Value']
    dwh_pass = ssm.get_parameter(Name='adapt-dwh-pass',WithDecryption=True)['Parameter']['Value']
    dwh_port = 5439
    dwh_db = 'adapt'
    tmp_dir = args["TempDir"]

    amorphic_reader = Read(dlz_bucket, spark=spark)
    amorphic_writer = Write(lz_bucket,glue_context)
    dwh_reader = DwhRead("redshift", dwh_host, dwh_port, dwh_db, dwh_user, dwh_pass, tmp_dir)
    ###############################################################################################################

    base_components = json.loads(args['base_data']) # {'table':'db.table1','unique_keys':['id'],datastore':'s3','header' : False}
    
    base_domain_name = base_components['table'].split('.')[0].strip()
    base_data = base_components['table'].split('.')[1].strip()
    base_pk = base_components['unique_keys']

    comp_config = json.loads(args['comp_config'])

    
    # Optional Params
    base_data_store = base_components['data_store'].lower() if 'data_store' in args['base_data'] else 's3'
    base_in_format = base_components['format'].lower() if 'format' in args['base_data'] else 'csv'
    base_delim = base_components['delimiter'] if 'delimiter' in args['base_data'] else ','
    base_header = str_to_bool(base_components['header']) if 'header' in args['base_data'] else True
    base_columns = base_components['columns'] if 'columns' in args['base_data'] else None
    base_filter = base_components['filter'] if 'filter' in args['base_data'] else "1=1"
    base_reader_class = dwh_reader if base_data_store.lower() == 'redshift' else amorphic_reader
    
    cmp_components = json.loads(args['comp_data']) # {'table':'db.table2','unique_keys':['id'],'datastore':'redshift','header' : False}
    
    cmp_domain_name = cmp_components['table'].split('.')[0].strip()
    cmp_data = cmp_components['table'].split('.')[1].strip()
    cmp_pk = cmp_components['unique_keys']

    # Optional Params
    cmp_data_store = cmp_components['data_store'].lower() if 'data_store' in args['comp_data'] else 's3'
    cmp_in_format = cmp_components['format'].lower() if 'format' in args['comp_data'] else 'csv'
    cmp_delim = cmp_components['delimiter'] if 'delimiter' in args['comp_data'] else ','
    cmp_header = str_to_bool(cmp_components['header']) if 'header' in args['comp_data'] else True
    cmp_columns = cmp_components['columns'] if 'columns' in args['comp_data'] else None
    cmp_filter = cmp_components['filter'] if 'filter' in args['comp_data'] else "1=1"
    cmp_reader_class = dwh_reader if cmp_data_store.lower() == 'redshift' else amorphic_reader

    join_keys = {'base_pk' :base_pk, 'cmp_pk':cmp_pk}
    ########################################### Read Module #######################################################

    #reading Data
    df_base = read_dataset(base_data_store,reader_class=base_reader_class
                           ,r_domain=base_domain_name,r_dataset=base_data
                           ,in_format=base_in_format,header=base_header
                           ,delimiter = base_delim
                           ).filter(base_filter)
    # df_base.show(5)
    if base_columns :
        df_base = df_base.toDF(*base_columns)

    # df_cmp = read_from_jdbc(oracle_properties,cmp_data)
    # df_cmp = read_from_jdbc_conn(oracle_properties,cmp_data)
    df_cmp = read_dataset(cmp_data_store,reader_class=cmp_reader_class
                          ,r_domain=cmp_domain_name,r_dataset=cmp_data
                          ,in_format=cmp_in_format, header= cmp_header
                          ,delimiter = cmp_delim
                          ).filter(cmp_filter)
    # Add header
    if cmp_columns :
        df_cmp = df_cmp.toDF(*cmp_columns)
    if not cmp_header and cmp_columns is None :
        df_cmp = df_cmp.toDF(*df_base.columns) # Copies header from base data if not present and not passed in config
        # df_cmp.show(5)
    ###############################################################################################################
    
    ########################################## Compare Module #####################################################

    LOGGER.info("In main, Starting Data Comparision")
    df_cmp_master = data_comp(amorphic_writer,df_base,df_cmp,join_keys,comp_config)
    master_cols = df_cmp_master.columns
    # Add table names and filters
    df_cmp_master = df_cmp_master.withColumn('base_table',lit(str(base_domain_name)+'.'+str(base_data)))\
                                .withColumn('comp_table',lit(str(cmp_domain_name)+'.'+str(cmp_data)))\
                                .withColumn('base_filters',when(lit(base_filter)=="1=1",None).otherwise(base_filter))\
                                .withColumn('comp_filters',when(lit(cmp_filter)=="1=1",None).otherwise(cmp_filter))\
                                .select(*master_cols,'base_filters','comp_filters')
                                
                                
    write_dataset(amorphic_writer,df_cmp_master,'domain_name','mismatch_details'
				,upload_date=EPOCH)
    ###############################################################################################################


    print("End of script")



if __name__ == "__main__":
  main()
