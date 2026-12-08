import os
from pyiceberg.catalog import load_catalog

def s3_client():
    import boto3
    from botocore.config import Config
    return boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'],
                        aws_access_key_id=os.environ['S3_ACCESS_KEY'],
                        aws_secret_access_key=os.environ['S3_SECRET_KEY'],
                        region_name='us-east-1', config=Config(s3={'addressing_style': 'path'}))

def catalog(cfg):
    cfg.work.mkdir(parents=True, exist_ok=True)
    options = {'type': 'sql', 'uri': f'sqlite:///{cfg.work}/catalog.db',
               'warehouse': (cfg.work / 'warehouse').as_uri()}
    if cfg.backend == 's3':
        options.update({'warehouse': f"s3://{os.environ['S3_BUCKET']}/{cfg.run_id}/warehouse",
                        's3.endpoint': os.environ['S3_ENDPOINT'],
                        's3.access-key-id': os.environ['S3_ACCESS_KEY'],
                        's3.secret-access-key': os.environ['S3_SECRET_KEY'],
                        's3.region': 'us-east-1', 's3.force-virtual-addressing': 'false'})
    return load_catalog('homework', **options)

def prepare_s3():
    from botocore.exceptions import ClientError
    client = s3_client()
    try:
        client.head_bucket(Bucket=os.environ['S3_BUCKET'])
    except ClientError as exc:
        if exc.response['ResponseMetadata']['HTTPStatusCode'] != 404:
            raise
        client.create_bucket(Bucket=os.environ['S3_BUCKET'])

def create_table(cat, name, schema, partition_month=False):
    from pyiceberg.transforms import MonthTransform
    cat.create_namespace_if_not_exists(name.split('.')[0])
    # Let the catalog assign Iceberg field IDs to the Arrow schema first.
    table = cat.create_table(name, schema, properties={'format-version': '2',
                            'write.parquet.compression-codec': 'zstd'})
    if partition_month:
        with table.update_spec() as spec:
            spec.add_field('published_at', MonthTransform(), 'published_month')
    return table
