import csv
import hashlib
import json
import pyarrow as pa
from .config import FIELDS
from .catalog import create_table
from .io import save_json

def csv_rows(path, stats):
    # Same physical-line CSV contract as HW3. All failures are counted explicitly.
    # Profiling checks that a whole-record parser gives the same record count.
    with path.open(encoding='utf-8', newline='') as stream:
        for line in stream:
            stats['physical_lines'] += 1
            if not line.strip():
                stats['blank'] += 1
                continue
            try:
                values = next(csv.reader([line]))
            except csv.Error:
                values = []
            if len(values) != len(FIELDS):
                stats['malformed'] += 1
                if len(stats['malformed_examples']) < 10:
                    stats['malformed_examples'].append({'line': stats['physical_lines'], 'field_count': len(values)})
                continue
            if values[0].strip().lower() == 'source' or values[11].strip().lower() == 'role':
                stats['headers'] += 1
                continue
            stats['valid'] += 1
            yield dict(zip(FIELDS, values))

def run(cfg, cat):
    with cfg.source.open('rb') as f:
        digest = hashlib.file_digest(f, 'sha256').hexdigest()
    manifest = json.loads((cfg.root/'reference/input-manifest.json').read_text(encoding='utf-8'))
    expected = next(x['sha256'] for x in manifest if x['destination'] == 'data/it_vacancies_2024.csv')
    if digest != expected:
        raise ValueError('Input SHA-256 does not match the copied dataset')
    schema = pa.schema([(name, pa.string()) for name in FIELDS])
    table = create_table(cat, 'bronze.vacancies', schema)
    stats = dict(physical_lines=0, blank=0, malformed=0, headers=0, valid=0, malformed_examples=[], sha256=digest)
    rows = []
    with table.transaction() as tx:
        for row in csv_rows(cfg.source, stats):
            rows.append(row)
            if len(rows) >= 4096:
                tx.append(pa.Table.from_pylist(rows, schema=schema))
                rows.clear()
        if rows:
            tx.append(pa.Table.from_pylist(rows, schema=schema))
    with cfg.source.open(encoding='utf-8', newline='') as f:
        stats['whole_csv_records'] = sum(1 for _ in csv.reader(f))
    if stats['whole_csv_records'] != stats['physical_lines']:
        raise ValueError('Multiline CSV requires an explicit compatibility decision')
    table.refresh()
    save_json(cfg.report/'bronze.json', stats)
    return table, stats
