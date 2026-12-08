"""Create submission evidence only after both real runs and restart checks pass."""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import tarfile
import tempfile
from lakehouse.config import Config
from lakehouse.catalog import catalog
from lakehouse.io import save_json, table_digest

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--run-id',required=True)
    args=p.parse_args()
    root=Path('/workspace')
    local=Config(args.run_id,'local')
    remote=Config(args.run_id,'s3')
    for cfg in (local,remote):
        assert json.loads((cfg.report/'run-manifest.json').read_text())['status']=='passed'
        assert json.loads((cfg.report/'restart-verification.json').read_text())['status']=='passed'
    result={}
    a=catalog(local).load_table('gold.skill_salary')
    b=catalog(remote).load_table('gold.skill_salary')
    for tag in ('hw3','current'):
        hashes=[]
        for table in (a,b):
            sid=table.metadata.refs[tag].snapshot_id if tag!='current' else None
            hashes.append(table_digest(table,sid))
        assert hashes[0]==hashes[1],(tag,hashes)
        result[tag]={'local_sha256':hashes[0],'s3_sha256':hashes[1],'equal':True}
    for cfg in (local,remote):
        save_json(cfg.report/'backend-comparison.json',result)
    # Archive all local tables (including Bronze) so no referenced data is omitted.
    # Preserve container paths /workspace/data/<run>/local at restoration time.
    out=root/'artifacts'
    out.mkdir(exist_ok=True)
    archive=out/f'{args.run_id}-local-iceberg.tar.gz'
    with tarfile.open(archive,'w:gz') as tar:
        tar.add(local.work/'warehouse',arcname=f'data/{args.run_id}/local/warehouse')
        # SQLite backup avoids an inconsistent DB/WAL copy.
        with tempfile.TemporaryDirectory() as temp:
            backup=Path(temp)/'catalog.db'
            with sqlite3.connect(local.work/'catalog.db') as source, sqlite3.connect(backup) as dest:
                source.backup(dest)
            tar.add(backup,arcname=f'data/{args.run_id}/local/catalog.db')
    with archive.open('rb') as f:
        digest=hashlib.file_digest(f,'sha256').hexdigest()
    save_json(out/'manifest.json',{'archive':archive.name,'bytes':archive.stat().st_size,'sha256':digest,
        'restore_root':'/workspace','run_id':args.run_id,'contains':['SQLite catalog','Bronze','Silver','Gold','all snapshots and tag hw3']})
    print(json.dumps({'backend_comparison':result,'archive':str(archive),'sha256':digest}))

if __name__=='__main__':
    main()
