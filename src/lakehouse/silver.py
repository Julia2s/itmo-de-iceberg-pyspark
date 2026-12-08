import unicodedata
from pyspark.sql import functions as F, types as T
from .config import ROLE, RATES

@F.udf(T.ArrayType(T.StringType(), containsNull=False))
def normalized_skills(raw):
    # Python strip and NFC preserve the exact Unicode semantics of HW3.
    return sorted({unicodedata.normalize('NFC', s.strip().lower())
                   for s in (raw or '').split(';') if s.strip()})

def transform(df, as_of):
    df = df.filter(F.trim('role') == ROLE)
    for field in ('snapshot_date', 'published_at', 'salary_from', 'salary_to', 'gross'):
        df = df.withColumnRenamed(field, field + '_raw')
    df = (df.withColumn('published_at', F.to_date('published_at_raw'))
          .withColumn('snapshot_date', F.to_date('snapshot_date_raw'))
          .withColumn('skills', normalized_skills('key_skills')))
    for field in ('salary_from', 'salary_to'):
        value = F.regexp_replace(F.regexp_replace(F.trim(F.col(field+'_raw')), ' ', ''), ',', '.').cast('double')
        df = df.withColumn(field, F.when((value > 0) & (~F.isnan(value)) & (value < float('inf')), value))
    raw_gross = F.lower(F.trim('gross_raw'))
    df = df.withColumn('gross', F.when(raw_gross.isin('true', '1', 'yes', 'да'), True)
                       .when(raw_gross.isin('false', '0', 'no', 'нет', ''), False))
    df = df.withColumn('currency', F.upper(F.trim(F.when(F.col('currency') == '', 'RUB').otherwise(F.col('currency')))))
    rates = F.create_map(*[x for k, v in RATES.items() for x in (F.lit(k), F.lit(v))])
    base = F.when(F.col('salary_from').isNotNull() & F.col('salary_to').isNotNull(),
                  (F.col('salary_from') + F.col('salary_to')) / 2).otherwise(F.coalesce('salary_from', 'salary_to'))
    # Compatibility salary retains HW3 gross=false fallback; stricter quality is separate.
    df = df.withColumn('salary_hw3_rub', base * rates[F.col('currency')] *
                       F.when(F.coalesce(F.col('gross'), F.lit(False)), .87).otherwise(1.))
    checks = {
        # Without these fields records cannot be traced to a source vacancy.
        'missing_identity': (F.trim('source') == '') | (F.trim('vacancy_id') == '') |
                            F.col('source').isNull() | F.col('vacancy_id').isNull(),
        # Invalid/future publication dates cannot be assigned a trustworthy month.
        'bad_published_at': F.col('published_at').isNull() | (F.col('published_at') > F.lit(as_of).cast('date')),
        # Nonempty invalid numeric fields indicate a failed conversion, not missing pay.
        'bad_salary_number': ((F.trim('salary_from_raw') != '') & F.col('salary_from').isNull()) |
                             ((F.trim('salary_to_raw') != '') & F.col('salary_to').isNull()),
        # Reversed bounds usually indicate a malformed salary interval.
        'reversed_salary': F.coalesce(F.col('salary_from') > F.col('salary_to'), F.lit(False)),
        # This is a configurable study rule, not proof that an outlier is incorrect.
        'salary_out_of_range': F.coalesce(~F.col('salary_hw3_rub').between(10000., 2000000.), F.lit(False)),
        # Unknown currencies/gross flags prevent an unambiguous net conversion.
        'unknown_currency': (~F.col('currency').isin(*RATES)) & base.isNotNull(),
        'unknown_gross': F.col('gross').isNull() & base.isNotNull(),
        # Every skill must occur once per vacancy to prevent inflated stack counts.
        'bad_skills': (F.size('skills') != F.size(F.array_distinct('skills'))) |
                      F.exists('skills', lambda x: x.isNull() | (x == '')),
    }
    for name, condition in checks.items():
        df = df.withColumn(name, F.coalesce(condition, F.lit(False)))
    df = df.withColumn('quality_errors', F.filter(F.array(*[
        F.when(F.col(name), F.lit(name)) for name in checks]), lambda x: x.isNotNull()))
    invalid_salary = F.col('reversed_salary') | F.col('salary_out_of_range') | F.col('unknown_currency') | F.col('unknown_gross')
    df = df.withColumn('salary_net_rub', F.when(~invalid_salary, F.col('salary_hw3_rub')))
    return df, list(checks)

def split_and_measure(df, checks):
    metrics = df.agg(F.count('*').alias('segment_rows'),
                     *[F.sum(F.col(c).cast('long')).alias(c) for c in checks],
                     F.sum((F.size('skills') > 0).cast('long')).alias('rows_with_skills'),
                     F.count('salary_hw3_rub').alias('hw3_salary_rows'),
                     F.count('salary_net_rub').alias('valid_salary_rows')).first().asDict()
    if metrics['bad_skills']:
        raise ValueError('Skill normalization invariant failed')
    quarantine = df.filter(F.col('missing_identity') | F.col('bad_published_at'))
    valid = df.filter(~F.col('missing_identity') & ~F.col('bad_published_at'))
    metrics['quarantined'] = quarantine.count()
    metrics['silver_rows'] = metrics['segment_rows'] - metrics['quarantined']
    return valid, quarantine, metrics
