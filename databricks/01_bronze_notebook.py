# Databricks notebook source
import json
from pyspark.sql.functions import *

dbutils.widgets.text('batch_id', '')
dbutils.widgets.text('batch_info', '[]')
dbutils.widgets.text('container', 'landing')

batch_id = dbutils.widgets.get('batch_id')
batch_info = json.loads(dbutils.widgets.get('batch_info'))
container = dbutils.widgets.get('container')

storage_account = "<your-storage-account>"

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    dbutils.secrets.get(scope="<your-secret-scope>", key="<storage-key-secret>")
)

source_root = (
    f'abfss://{container}@{storage_account}.dfs.core.windows.net/'
    f'healthcare/sql/{batch_id}'
)

spark.sql('CREATE SCHEMA IF NOT EXISTS bronze')

for item in batch_info:
    table_name = item['table_name']
    expected_rows = int(item['copied_rows'])
    target = f'bronze.{table_name}'

    if expected_rows == 0:
        print(f'No source rows: {table_name}')
        continue

    df = spark.read.parquet(f'{source_root}/{table_name}')

    bronze_df = df.select(
        '*',
        lit(batch_id).alias('batch_id'),
        lit(item['load_mode']).alias('load_mode'),
        col('_metadata.file_path').alias('source'),
        current_timestamp().alias('ingestion_time')
    )

    bronze_df.write \
        .format('delta') \
        .mode('append') \
        .option('mergeSchema', 'true') \
        .saveAsTable(target)

    print(f'Loaded: {target}, rows: {expected_rows}')
