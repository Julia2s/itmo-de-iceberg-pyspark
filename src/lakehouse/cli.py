import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time
from .config import Config, PROJECTION, spark_session, save_environment
from .catalog import catalog, prepare_s3, s3_client
from .io import save_json, read_spark, write_spark, table_evidence

def run(cfg):
    from . import bronze, silver, gold, compare
    if (cfg.work/'catalog.db').exists():
        raise ValueError('Run already exists; choose a new run-id. Existing snapshots are preserved.')
    started = time.monotonic()
    cfg.report.mkdir(parents=True,exist_ok=True)
    save_environment(cfg)
    if cfg.backend == 's3':
        prepare_s3()
    cat = catalog(cfg)
    print('STAGE bronze',flush=True)
    bt, bs = bronze.run(cfg,cat)
    save_json(cfg.report/'tables/bronze.json',table_evidence(bt))
    spark = spark_session()
    try:
        print('STAGE silver',flush=True)
        raw = read_spark(spark,bt,cfg.work/'transport/bronze',columns=PROJECTION)
        df, checks = silver.transform(raw,cfg.as_of)
        df = df.cache()
        clean, quarantine, qs = silver.split_and_measure(df,checks)
        save_json(cfg.report/'quality.json',qs)
        if qs['quarantined']:
            quarantine.write.parquet(str(cfg.report/'quarantine'))
        st = write_spark(clean,cat,'silver.devops_vacancies',cfg.work/'transport/silver-out',partition_month=True)
        save_json(cfg.report/'tables/silver.json',table_evidence(st))
        df.unpersist()
        print('STAGE gold',flush=True)
        stored = read_spark(spark,st,cfg.work/'transport/silver-in',columns=['skills','salary_net_rub'])
        agg = gold.aggregate(stored).cache()
        agg.count()
        gt = write_spark(gold.threshold(agg,30),cat,'gold.skill_salary',cfg.work/'transport/gold30',properties={'median_threshold':'30'})
        gt.manage_snapshots().create_tag(gt.current_snapshot().snapshot_id,'hw3').commit()
        gt = write_spark(gold.threshold(agg,10),cat,'gold.skill_salary',cfg.work/'transport/gold10',overwrite=True,properties={'median_threshold':'10'})
        agg.unpersist()
    finally:
        spark.stop()
    print('STAGE comparisons',flush=True)
    old,current = gold.read_versions(cfg,cat)
    comparison = compare.compare(cfg,old,current)
    evidence = table_evidence(gt)
    save_json(cfg.report/'tables/gold.json',evidence)
    if cfg.backend == 's3':
        client=s3_client()
        objects=[]
        for page in client.get_paginator('list_objects_v2').paginate(Bucket=os.environ['S3_BUCKET'],Prefix=cfg.run_id+'/'):
            objects.extend({'key':r['Key'],'bytes':r['Size'],'etag':r['ETag']} for r in page.get('Contents',[]))
        save_json(cfg.report/'s3-objects.json',objects)
    save_json(cfg.report/'run-manifest.json',{'run_id':cfg.run_id,'backend':cfg.backend,'as_of':cfg.as_of,
        'finished_utc':datetime.now(timezone.utc).isoformat(),'elapsed_seconds':time.monotonic()-started,
        'input_sha256':bs['sha256'],'status':'passed','comparison':comparison})
    print(json.dumps(comparison,ensure_ascii=False),flush=True)

def verify(cfg):
    from .gold import read_versions
    from .compare import compare
    with cfg.source.open('rb') as source:
        actual=hashlib.file_digest(source,'sha256').hexdigest()
    expected=json.loads((cfg.report/'run-manifest.json').read_text())['input_sha256']
    if actual != expected:
        raise ValueError('Verification input changed since the original run')
    cat=catalog(cfg)
    old,current=read_versions(cfg,cat)
    result=compare(cfg,old,current)
    save_json(cfg.report/'restart-verification.json',{'status':'passed','verified_utc':datetime.now(timezone.utc).isoformat(),'comparison':result})
    print(json.dumps(result))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['run', 'verify'])
    parser.add_argument('--backend', choices=['local', 's3'], default='local')
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--as-of', default='2026-12-08')
    args = parser.parse_args()
    cfg = Config(args.run_id, args.backend, args.as_of)

    # Large-block reads avoid slow repeated I/O over the Windows bind mount.
    import shutil
    import tempfile
    with tempfile.TemporaryDirectory(prefix='lakehouse-input-') as cache:
        cached = Path(cache) / 'vacancies.csv'
        with cfg.source.open('rb') as source, cached.open('wb') as dest:
            shutil.copyfileobj(source, dest, length=8 * 1024 * 1024)
        cfg.input_path = cached
        if args.command == 'run':
            run(cfg)
        else:
            verify(cfg)


if __name__ == '__main__':
    main()
