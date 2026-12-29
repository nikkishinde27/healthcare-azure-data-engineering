# Databricks notebook source
import json
from uuid import UUID
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text('batch_id', '')
dbutils.widgets.text('batch_info', '[]')

batch_id = dbutils.widgets.get('batch_id')
batch_info = json.loads(dbutils.widgets.get('batch_info'))

# create silver and quarantine schema
silver_schema = 'silver' 
quarantine_schema = 'quarantine'
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {silver_schema}')
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {quarantine_schema}')

tables = {
    'hospitals': ('hospital_id', "hospital_name IS NOT NULL AND hospital_name <> ''"),
    'departments': ('department_id', "department_name IS NOT NULL AND department_name <> ''"),
    'providers': ('provider_id', "provider_name IS NOT NULL AND provider_name <> ''"),
    'patients': ('patient_id',
        "patient_name IS NOT NULL AND patient_name <> '' AND birth_date IS NOT NULL "
        'AND birth_date <= CAST(ingestion_time AS DATE)'),
    'insurance_plans': ('plan_id', "plan_name IS NOT NULL AND plan_name <> ''"),
    'appointments': ('appointment_id',
        "status IN ('BOOKED','CHECKED_IN','IN_PROGRESS','COMPLETED','CANCELLED','NO_SHOW')"),
    'encounters': ('encounter_id',
        'admitted_at IS NOT NULL AND (discharged_at IS NULL OR discharged_at >= admitted_at)'),
    'claims': ('claim_id',
        'billed_amount >= 0 AND paid_amount >= 0 '
        "AND status IN ('DRAFT','SUBMITTED','APPROVED','DENIED','PAID','VOID')"),
    'prescriptions': ('prescription_id',
        "medication_name IS NOT NULL AND medication_name <> '' AND quantity_ordered > 0"),
    'lab_results': ('lab_result_id',
        "test_code IS NOT NULL AND test_code <> '' AND result_version >= 1")
}

def process_table(table_name, key, business_rule):

    source = f'bronze.{table_name}'
    target = f'{silver_schema}.{table_name}'
    quarantine = f'{quarantine_schema}.{table_name}'

    # A table with no rows in any load yet has no Bronze table
    if not spark.catalog.tableExists(source):
        print(f'No Bronze table yet: {table_name}')
        return


    # Process only the requested delivery because Bronze retains earlier batches.
    raw = spark.table(source).filter(F.col('batch_id') == batch_id)

    # Preserve the received values so rejected records can be investigated
    # even after the working values have been cleaned.
    df = raw.withColumn('_original', F.struct(*raw.columns))

    # Remove unwanted spaces from business values without changing
    # the identifiers and file paths used to trace the delivery.
    for column, data_type in raw.dtypes:
        if data_type == 'string' and column not in [
            'batch_id', 'load_mode', 'source'
        ]:
            df = df.withColumn(column, F.trim(F.col(column)))

    # Make equivalent business codes consistent so validation and report
    # filters treat values such as "paid" and "PAID" the same way.
    for column in [
        'status', 'gender', 'plan_type', 'specialty',
        'encounter_type', 'currency_code',
        'frequency_code', 'abnormal_flag'
    ]:
        if column in raw.columns:
            df = df.withColumn(column, F.upper(F.col(column)))

    # Reject repeated IDs within this batch rather than arbitrarily choosing
    # which record should update Silver.
    df = df.withColumn(
        '_id_count',
        F.count('*').over(Window.partitionBy(key))
    )

    # Every accepted record needs a usable identity and source version.
    # These checks also apply to deletion records.
    core_valid = (
        (F.col(key) > 0)
        & F.col('updated_at').isNotNull()
        & F.col('is_deleted').cast('int').isin(0, 1)
        & (F.col('_id_count') == 1)
    )

    # A deletion can be processed even when its descriptive business fields
    # are incomplete. It must still pass the identity/version checks above.
    deleted = F.col('is_deleted').cast('int') == 1
    business_valid = deleted | F.expr(business_rule)

    # Missing values can make a condition NULL; treat that as a failed check
    # so an uncertain record cannot accidentally enter Silver.
    # Record the first failing category to guide investigation.
    df = df.withColumn(
        'validation_reason',
        F.when(
            ~F.coalesce(core_valid, F.lit(False)),
            F.lit('Check ID, duplicate ID, updated_at and deletion flag')
        ).when(
            ~F.coalesce(business_valid, F.lit(False)),
            F.lit('Business validation failed: ' + business_rule)
        )
    )

    # Silver receives cleaned records that passed both validation groups.
    # Temporary validation fields are excluded from the reporting data.
    valid = (
        df.filter(F.col('validation_reason').isNull())
        .select(*raw.columns)
    )

    # Quarantine receives the original values and rejection reason,
    # allowing support to see exactly what arrived from the source.
    invalid = (
        df.filter(F.col('validation_reason').isNotNull())
        .select('_original.*', 'validation_reason')
    )

    # Make retries safe: replace this batch's rejected records instead of
    # adding another copy. Keep rejection history from other batches.
    # An empty rejected set clears any previous rejections for this batch.
    (
        invalid.write
        .format('delta')
        .mode('overwrite')
        .option('replaceWhere', f"batch_id = '{batch_id}'")
        .saveAsTable(quarantine)
    )

    # The first delivery establishes the Silver table.
    # Later deliveries must update its existing records.
    if not spark.catalog.tableExists(target):

        valid.write \
            .format('delta') \
            .mode('errorifexists') \
            .saveAsTable(target)

    else:

        # Stop unexpected schema changes before they silently change
        # the data contract used by downstream reports.
        if dict(valid.dtypes) != dict(spark.table(target).dtypes):
            raise ValueError(
                f'Schema changed; review before loading: {target}'
            )

        # Match by business ID so incremental deliveries update existing
        # records instead of creating duplicate reporting rows.
        #
        # Accept only newer source versions. Older deliveries and retries
        # must not overwrite a newer accepted value.
        #
        # Keep soft-delete records in Silver so an older delivery cannot
        # reinsert a previously deleted record.
        (
            DeltaTable.forName(spark, target)
            .alias('t')
            .merge(valid.alias('s'), f't.{key} = s.{key}')
            .whenMatchedUpdateAll(
                condition='s.updated_at > t.updated_at'
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    # Report validation results for monitoring. These counts describe
    # accepted/rejected candidates, not actual merge inserts and updates.
    print(
        f'{table_name}: valid={valid.count()}, rejected={invalid.count()}'
    )

# Apply the same processing policy to every table while allowing each
# table to supply its own business key and validation condition.
for table_name, (key, business_rule) in tables.items():
    process_table(table_name, key, business_rule)
