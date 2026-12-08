"""Run with an EMPTY Docker volume mounted over data/<run-id>/local."""
import argparse
import hashlib
import json
from pathlib import Path
import tarfile
from lakehouse.config import Config
from lakehouse.catalog import catalog
from lakehouse.io import save_json, table_digest

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--run-id',required=True)
    args=parser.parse_args()
    cfg=Config(args.run_id)
    if (cfg.work/'catalog.db').exists():
        raise ValueError('Restore check requires a separate EMPTY volume, not the original catalog')
    manifest=json.loads((cfg.root/'artifacts/manifest.json').read_text())
    archive=cfg.root/'artifacts'/manifest['archive']
    with archive.open('rb') as f:
        assert hashlib.file_digest(f,'sha256').hexdigest()==manifest['sha256']
    with tarfile.open(archive) as tar:
        for member in tar.getmembers():
            resolved=(cfg.root/member.name).resolve()
            if not resolved.is_relative_to(cfg.work):
                raise ValueError('Unexpected archive member outside restored run')
        tar.extractall(cfg.root,filter='data')
    cat=catalog(cfg)
    table=cat.load_table('gold.skill_salary')
    expected=json.loads((cfg.report/'backend-comparison.json').read_text())
    hashes={}
    for tag in ('hw3','current'):
        sid=table.metadata.refs[tag].snapshot_id if tag!='current' else None
        hashes[tag]=table_digest(table,sid)
        assert hashes[tag]==expected[tag]['local_sha256']
    counts={name:cat.load_table(name).scan().count() for name in ('bronze.vacancies','silver.devops_vacancies','gold.skill_salary')}
    save_json(cfg.report/'restore-verification.json',{'status':'passed','isolated_volume':True,'counts':counts,'gold_sha256':hashes})
    print(json.dumps(counts))

if __name__=='__main__':
    main()
