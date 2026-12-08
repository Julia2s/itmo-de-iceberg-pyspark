from dataclasses import dataclass
from pathlib import Path
import re

FIELDS = ['source', 'vacancy_id', 'status', 'snapshot_date', 'published_at',
          'area', 'employer_id', 'employer_inn', 'employer_ogrn', 'employer_name',
          'name', 'role', 'sphere', 'salary_from', 'salary_to', 'currency', 'gross',
          'experience', 'schedule', 'employment', 'key_skills', 'description', 'url']
ROLE = 'DevOps-инженер'
RATES = {'RUR': 1., 'RUB': 1., 'USD': 90., 'EUR': 100., 'KZT': .19}
PROJECTION = ['source', 'vacancy_id', 'snapshot_date', 'published_at', 'role',
              'salary_from', 'salary_to', 'currency', 'gross', 'key_skills']

@dataclass
class Config:
    run_id: str
    backend: str = 'local'
    as_of: str = '2026-12-08'
    root: Path = Path('/workspace')
    input_path: Path | None = None

    def __post_init__(self):
        from datetime import date
        date.fromisoformat(self.as_of)
        if not re.fullmatch(r'[a-zA-Z0-9_-]+', self.run_id):
            raise ValueError('run-id must contain only letters, digits, hyphens or underscores')
        if self.backend not in ('local', 's3'):
            raise ValueError('Unknown backend')

    @property
    def work(self):
        return self.root / 'data' / self.run_id / self.backend

    @property
    def report(self):
        return self.root / 'report' / self.run_id / self.backend

    @property
    def source(self):
        return self.input_path or self.root / 'data/it_vacancies_2024.csv'

def spark_session():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master('local[2]').appName('DevOps Iceberg Lakehouse')
             .config('spark.driver.memory', '1g')
             .config('spark.sql.shuffle.partitions', '4')
             .config('spark.default.parallelism', '2')
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.sql.ansi.enabled', 'false')
             .config('spark.ui.enabled', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark


def save_environment(cfg):
    """Record execution metadata alongside calculation results."""
    import sys
    import platform
    import subprocess
    from importlib.metadata import distributions
    from .io import save_json
    save_json(cfg.report / 'environment.json', {
        'python': sys.version,
        'platform': platform.platform(),
        'java': subprocess.run(['java', '-version'], capture_output=True, text=True).stderr,
        'packages': {d.metadata['Name']: d.version for d in distributions()},
    })
