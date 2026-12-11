import json
from pyspark.sql import SparkSession
from v2.spark_pipeline import catalog_session_configs
CATALOG='silver_v2_local'; WAREHOUSE='o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse'; NAMESPACE='silver_v2_prod_main'; TABLE=f'{CATALOG}.{NAMESPACE}.publication_v2'; STAGING=f'{CATALOG}.{NAMESPACE}.staging_v2'
b=SparkSession.builder.appName('Silver-Iceberg-Metadata-Probe')
for k,v in catalog_session_configs(CATALOG,WAREHOUSE,'http://ozone-s3g:9878'): b=b.config(k,v)
s=b.config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions').getOrCreate(); s.sparkContext.setLogLevel('ERROR')
try:
 r={'table':TABLE,'warehouse':WAREHOUSE,'namespace':NAMESPACE,'table_exists':s.catalog.tableExists(TABLE),'staging_exists':s.catalog.tableExists(STAGING)}
 if r['table_exists']:
  r['schema']=[{'name':f.name,'type':f.dataType.simpleString(),'nullable':f.nullable} for f in s.table(TABLE).schema]
  r['properties']={x['key']:x['value'] for x in s.sql(f'SHOW TBLPROPERTIES {TABLE}').collect()}
  r['snapshots']=[x.asDict() for x in s.sql(f'SELECT snapshot_id,operation,committed_at,summary FROM {TABLE}.snapshots').collect()]
  r['refs']=[x.asDict() for x in s.sql(f'SELECT * FROM {TABLE}.refs').collect()]
  r['files_count']=s.sql(f'SELECT count(*) n FROM {TABLE}.files').collect()[0]['n']
  r['row_count']=s.table(TABLE).count()
  r['record_types']=[x.asDict() for x in s.sql(f'SELECT record_type,count(*) n FROM {TABLE} GROUP BY record_type').collect()]
 print(json.dumps(r,default=str,ensure_ascii=False))
finally: s.stop()
