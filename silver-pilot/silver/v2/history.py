"""Distributed D1/D6 evidence gates; conflicting listings are isolated."""
from pyspark.sql import Window,functions as F


def annotate(observations,verified_identity_enabled=True):
    # Source and marketplace are already part of anchor hashes. No cross-source linking.
    anchors=(observations.where('valid AND url_anchor IS NOT NULL').groupBy('url_anchor')
             .agg(F.countDistinct('item_anchor').alias('_native_ids'),F.countDistinct('listing_id').alias('_listings')))
    rows=observations.join(anchors,'url_anchor','left').fillna(0,['_native_ids','_listings'])
    rows=rows.withColumn('_url_conflict',(F.col('_native_ids')>1)|(F.col('_listings')>1))
    dup=Window.partitionBy('source','batch_id','ingest_date','raw_hash')
    rows=rows.withColumn('duplicate_of',F.when(F.col('valid') & (F.col('observation_id')!=F.min('observation_id').over(dup)),F.min('observation_id').over(dup)))
    if not verified_identity_enabled:
        return (rows.withColumn('final_identity_status',F.when(F.col('_url_conflict'),'CONFLICT').otherwise(F.col('identity_status')))
                .withColumn('event_type',F.when(~F.col('valid'),'QUARANTINED').when(F.col('_url_conflict'),'IDENTITY_CONFLICT').otherwise('IDENTITY_REVIEW'))
                .withColumn('previous_observation_id',F.lit(None).cast('string')).withColumn('is_current',F.lit(False)))
    verified=rows.where('valid AND listing_id IS NOT NULL')
    batch=(verified.groupBy('listing_id','batch_id','ingest_date').agg(F.countDistinct('state_hash').alias('_states'))
           .where('_states > 1').select('listing_id').distinct().withColumn('_batch_conflict',F.lit(True)))
    url=verified.where('_url_conflict').select('listing_id').distinct().withColumn('_listing_url_conflict',F.lit(True))
    tied=(verified.groupBy('listing_id','event_time').agg(F.countDistinct('state_hash').alias('_states'))
          .where('event_time IS NULL OR _states > 1').select('listing_id').distinct().withColumn('_order_review',F.lit(True)))
    rows=rows.join(batch,'listing_id','left').join(url,'listing_id','left').join(tied,'listing_id','left')
    conflict=F.col('_url_conflict')|F.coalesce(F.col('_batch_conflict'),F.lit(False))|F.coalesce(F.col('_listing_url_conflict'),F.lit(False))
    rows=rows.withColumn('final_identity_status',F.when(conflict,'CONFLICT').otherwise(F.col('identity_status')))
    good=rows.where("valid AND final_identity_status = 'VERIFIED' AND coalesce(_order_review,false) = false")
    # Collapse equal states at one instant: no invented internal temporal order.
    states=(good.groupBy('listing_id','event_time').agg(F.min('observation_id').alias('_representative'),
            *[F.first(k).alias(k) for k in ('state_hash','price_hash','spec_hash','other_hash')]))
    chronological=Window.partitionBy('listing_id').orderBy('event_time')
    for k in ('_representative','price_hash','spec_hash','other_hash'):
        states=states.withColumn('_previous'+k,F.lag(k).over(chronological))
    price=F.col('price_hash')!=F.col('_previousprice_hash')
    spec=F.col('spec_hash')!=F.col('_previousspec_hash')
    other=F.col('other_hash')!=F.col('_previousother_hash')
    changes=price.cast('int')+spec.cast('int')+other.cast('int')
    states=states.withColumn('_event',F.when(F.col('_previous_representative').isNull(),'FIRST_SEEN')
            .when(changes>1,'MULTIPLE_FIELDS_CHANGED').when(price,'PRICE_CHANGED').when(spec,'SPEC_CHANGED')
            .when(other,'OTHER_FIELDS_CHANGED').otherwise('UNCHANGED'))
    latest=Window.partitionBy('listing_id')
    states=states.withColumn('_current_representative',F.when(F.col('event_time')==F.max('event_time').over(latest),F.col('_representative')))
    states=states.select('listing_id','event_time','_event','_previous_representative','_current_representative')
    rows=rows.join(states,['listing_id','event_time'],'left')
    # The product keeps the crawler's raw category even when taxonomy abstains.
    # Only a resolved taxonomy subcategory may become current; otherwise the raw
    # category is provenance, not canonical identity.
    taxonomy_resolved=F.get_json_object(F.col('classification_json'),'$.subcategory').isNotNull()
    rows=(rows.withColumn('event_type',F.when(~F.col('valid'),'QUARANTINED')
          .when(F.col('final_identity_status')=='CONFLICT','IDENTITY_CONFLICT')
          .when(F.col('final_identity_status')!='VERIFIED','IDENTITY_REVIEW')
          .when(F.col('_order_review'),'ORDER_REVIEW').otherwise(F.col('_event')))
          .withColumn('previous_observation_id',F.col('_previous_representative'))
          .withColumn('is_current',(F.col('observation_id')==F.col('_current_representative')) &
                      F.col('product.category').isNotNull() & taxonomy_resolved))
    # Canonical current projection must be injective across authoritative identities.
    candidates=rows.where('is_current').withColumn('_projection',F.sha2(F.to_json('product'),256))
    collisions=candidates.groupBy('_projection').count().where('count > 1')
    blocked=(candidates.join(collisions,'_projection').select('listing_id').distinct().withColumn('_projection_conflict',F.lit(True)))
    rows=rows.join(blocked,'listing_id','left')
    return (rows.withColumn('final_identity_status',F.when(F.col('_projection_conflict'),'CONFLICT').otherwise(F.col('final_identity_status')))
            .withColumn('event_type',F.when(F.col('_projection_conflict'),'IDENTITY_CONFLICT').otherwise(F.col('event_type')))
            .withColumn('is_current',F.coalesce(F.col('is_current'),F.lit(False)) & ~F.coalesce(F.col('_projection_conflict'),F.lit(False))))
