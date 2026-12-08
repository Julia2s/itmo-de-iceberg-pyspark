from pyspark.sql import functions as F
from .io import export_rows, table_evidence, save_json

def stacks(df):
    # Positional joins enumerate each unordered combination once, i < j < k.
    first = df.select('*', F.posexplode('skills').alias('i', 'a'))
    one = first.select(F.lit(1).alias('stack_size'), F.array('a').alias('skills'), 'salary_net_rub')
    second = first.select('*', F.posexplode('skills').alias('j', 'b')).filter('i < j')
    two = second.select(F.lit(2).alias('stack_size'), F.array('a', 'b').alias('skills'), 'salary_net_rub')
    third = second.select('*', F.posexplode('skills').alias('k', 'c')).filter('j < k')
    three = third.select(F.lit(3).alias('stack_size'), F.array('a', 'b', 'c').alias('skills'), 'salary_net_rub')
    return one.unionByName(two).unionByName(three)

def aggregate(df):
    return stacks(df).groupBy('stack_size', 'skills').agg(
        F.count('*').alias('vacancy_count'), F.count('salary_net_rub').alias('salary_count'),
        F.median('salary_net_rub').alias('raw_median'))

def threshold(df, minimum):
    return df.withColumn('median_salary', F.when(F.col('salary_count') >= minimum, F.col('raw_median'))).drop('raw_median').withColumn('median_threshold', F.lit(minimum))



def read_versions(cfg, cat):
    table = cat.load_table('gold.skill_salary')
    reference = table.metadata.refs['hw3'].snapshot_id
    old = list(export_rows(table, reference))
    current = list(export_rows(table))
    if not old or not current or any(r['median_threshold'] != 30 for r in old) or any(r['median_threshold'] != 10 for r in current):
        raise AssertionError('Incorrect historical/current threshold')
    save_json(cfg.report/'snapshots.json',table_evidence(table))
    return old,current
