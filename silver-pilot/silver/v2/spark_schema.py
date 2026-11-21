"""Explicit Spark contracts. No inference of floating point or product columns."""
from pyspark.sql import types as T
from .core import FIELDS

def struct(fields): return T.StructType([T.StructField(name,kind,True) for name,kind in fields])
S=T.StringType(); L=T.LongType(); B=T.BooleanType(); TS=T.TimestampType()
ATOMIC=struct([(k,S) for k in ('text_value',)]+[('number_value',T.DecimalType(30,6)),('boolean_value',B)]+
              [(k,S) for k in ('unit','qualifier','raw_value','raw_path','original_unit','relationship_id','mapping_id','observation_id',
                              'source','source_category')]+[('schema_version',T.IntegerType()),('input_sha256',S)])
SPEC=struct([('attributes',T.MapType(S,T.ArrayType(ATOMIC,False),False)),('unmapped',T.MapType(S,S,False))])
types={k:S for k in FIELDS}
types.update(original_price=T.DecimalType(20,4),price=T.DecimalType(20,4),discount_percent=T.DecimalType(9,4),
             rating=T.DecimalType(12,4),stock_quantity=L,review_count=L,is_pre_order=B,
             buying_options=T.ArrayType(S,False),crawler_at=TS,specifications=SPEC)
PRODUCT=struct([(k,types[k]) for k in FIELDS])
META=struct([(k,S) for k in ('observation_id','file_key','source','source_category','batch_id','ingest_date','logical_path',
                           'input_sha256','raw_line_sha256','raw_json','raw_line_base64','classification_json','listing_id',
                           'identity_status','identity_evidence','identity_method','url_anchor','item_anchor','candidate_id',
                           'raw_hash','state_hash','price_hash','spec_hash','other_hash')]+
            [('file_id',L),('schema_version',T.IntegerType()),('line_number',L),('valid',B),('issues',T.ArrayType(S,False)),
             ('event_time',TS),('mapped_paths',L),('technical_paths',L)])
OBSERVATION=T.StructType(META.fields+[T.StructField('product',PRODUCT)])
STORE=struct([(k,S) for k in ('record_type','record_key','policy_hash','payload_hash','payload_json','identity_status','event_type',
                            'observation_id','listing_id')]+[('valid',B),('is_current',B),('product',PRODUCT)])
STAGING=T.StructType(
    OBSERVATION.fields
    + [T.StructField('staging_run_id', S, False),
       T.StructField('staging_batch_id', S, False)]
)
