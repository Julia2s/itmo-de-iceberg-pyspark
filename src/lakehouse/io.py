"""Bounded Arrow/Parquet transport. Iceberg always plans the source snapshot."""
import csv
import hashlib
import json
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

def save_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')

def save_csv(path, rows, fields):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fields, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)

def read_spark(spark, table, directory, snapshot_id=None, columns=None):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    scan = table.scan(snapshot_id=snapshot_id)
    if columns:
        scan = scan.select(*columns)
    # The scanner handles active files and deletes, including historical snapshots.
    # Temporary files are an interchange format, never a replacement for Iceberg.
    for i, batch in enumerate(scan.to_arrow_batch_reader()):
        pq.write_table(pa.Table.from_batches([batch]), directory / f'{i:06d}.parquet')
    if not list(directory.glob('*.parquet')):
        schema = table.schema().as_arrow()
        if columns:
            schema = pa.schema([schema.field(c) for c in columns])
        pq.write_table(pa.Table.from_batches([], schema=schema), directory / 'empty.parquet')
    return spark.read.parquet(str(directory))

def write_spark(df, cat, name, directory, partition_month=False, overwrite=False, properties=None):
    from .catalog import create_table
    directory = Path(directory)
    df.write.mode('errorifexists').parquet(str(directory))
    files = sorted(directory.glob('*.parquet'))
    schema = pq.read_schema(files[0])
    table = cat.load_table(name) if overwrite else create_table(cat, name, schema, partition_month)
    target = table.schema().as_arrow()
    # One transaction makes a complete stage visible atomically, even with many batches.
    # Partitioned Silver uses Arrow tables of at most 8192 rows per append.
    if name.startswith('gold.'):
        # The aggregated output is small (~166k stacks), unlike the raw dataset.
        result = pa.concat_tables([pq.read_table(f).cast(target) for f in files])
        if overwrite:
            table.overwrite(result, snapshot_properties=properties or {})
        else:
            table.append(result, snapshot_properties=properties or {})
    else:
        with table.transaction() as tx:
            for file in files:
                for batch in pq.ParquetFile(file).iter_batches(batch_size=8192):
                    tx.append(pa.Table.from_batches([batch]).cast(target), snapshot_properties=properties or {})
    table.refresh()
    return table

def export_rows(table, snapshot_id=None):
    for batch in table.scan(snapshot_id=snapshot_id).to_arrow_batch_reader():
        yield from batch.to_pylist()

def table_evidence(table):
    return {'name': table.name(), 'location': table.location(),
            'schema': table.schema().model_dump(), 'partition_spec': table.spec().model_dump(),
            'current_snapshot_id': table.current_snapshot().snapshot_id,
            'snapshots': [s.model_dump() for s in table.metadata.snapshots],
            'refs': {k: v.model_dump(by_alias=True) for k, v in table.metadata.refs.items()},
            'partitions': table.inspect.partitions().to_pylist(),
            'files': table.inspect.files().to_pylist()}


def table_digest(table, snapshot_id=None):
    rows = sorted(export_rows(table, snapshot_id), key=lambda row: (row['stack_size'], row['skills']))
    payload = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(payload.encode()).hexdigest()
