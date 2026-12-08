from datetime import date
from itertools import combinations
from statistics import median
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
import pyarrow as pa
from pyspark.sql import types as T
from lakehouse.config import Config, spark_session, PROJECTION
from lakehouse.silver import transform, split_and_measure
from lakehouse.gold import aggregate, threshold
from lakehouse.catalog import catalog, create_table
from lakehouse.io import write_spark, read_spark

class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=spark_session()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, changes):
        base=dict(source='hh',vacancy_id='1',snapshot_date='2024-01-01',published_at='2024-01-01',
            role='DevOps-инженер',salary_from='100000',salary_to='',currency='RUR',gross='false',key_skills=' Linux;linux; Docker;е\u0308;')
        return self.spark.createDataFrame([dict(base,**row) for row in changes],T.StructType([T.StructField(c,T.StringType()) for c in PROJECTION]))

    def test_quality_and_salary(self):
        df,checks=transform(self.frame([{}, {'gross':'true','salary_to':'200000'},
            {'salary_from':'','salary_to':''},{'currency':'BYR'},
            {'salary_from':'200000','salary_to':'100000'},
            {'salary_from':'9999'},{'published_at':'2030-01-01'},
            {'gross':'unclear'},{'salary_from':'bad','salary_to':'120 000,50'},
            {'key_skills':''},{'role':'Программист, разработчик'}]),'2026-12-08')
        valid,quarantine,stats=split_and_measure(df,checks)
        rows=df.collect()
        self.assertEqual(stats['segment_rows'],10)
        self.assertEqual(stats['quarantined'],1)
        self.assertEqual(rows[0].skills,['docker','linux','ё'])
        self.assertEqual(rows[1].salary_net_rub,130500.)
        for i in (2,3,4,5,7):
            self.assertIsNone(rows[i].salary_net_rub)
        self.assertEqual(rows[8].salary_net_rub,120000.5)
        self.assertTrue(rows[8].bad_salary_number)
        self.assertEqual(rows[9].skills,[])

    def test_exact_median_combinations_and_thresholds(self):
        rows=[]
        expected={}
        for n in (9,10,29,30):
            skills=[f'base{n}','shared','third']
            pay=[float(10000+i*1000) for i in range(n)]
            rows += [(skills,x) for x in pay] + [(skills,None)]
            for k in (1,2,3):
                for combo in combinations(skills,k):
                    key=(k,tuple(combo))
                    count,values=expected.setdefault(key,[0,[]])
                    expected[key][0]+=n+1
                    values.extend(pay)
        schema=T.StructType([T.StructField('skills',T.ArrayType(T.StringType())),T.StructField('salary_net_rub',T.DoubleType())])
        agg=aggregate(self.spark.createDataFrame(rows,schema)).cache()
        for minimum in (10,30):
            actual=threshold(agg,minimum).collect()
            self.assertEqual(len(actual),len(expected))
            for row in actual:
                count,values=expected[(row.stack_size,tuple(row.skills))]
                self.assertEqual(row.vacancy_count,count)
                self.assertEqual(row.salary_count,len(values))
                self.assertEqual(row.median_salary,median(values) if len(values)>=minimum else None)
        agg.unpersist()

    def test_iceberg_month_partition_and_historical_read(self):
        with TemporaryDirectory() as temp:
            root=Path(temp)
            cfg=Config('test',root=root)
            cat=catalog(cfg)
            df=self.spark.createDataFrame([(date(2024,1,1),100.),(date(2024,2,2),200.)],['published_at','salary'])
            table=write_spark(df,cat,'silver.example',root/'stage',partition_month=True)
            self.assertIn('month',str(table.spec()))
            self.assertEqual(len(table.inspect.partitions()),2)
            snapshot=table.current_snapshot().snapshot_id
            table.manage_snapshots().create_tag(snapshot,'hw3').commit()
            table.overwrite(pa.Table.from_pylist([{'published_at':date(2024,3,3),'salary':300.}],schema=table.schema().as_arrow()))
            # A newly opened catalog simulates a separate reader process.
            reopened=catalog(cfg).load_table('silver.example')
            self.assertEqual(reopened.scan().count(),1)
            self.assertEqual(reopened.scan(snapshot_id=reopened.metadata.refs['hw3'].snapshot_id).count(),2)
            old=read_spark(self.spark,reopened,root/'read-old',snapshot_id=snapshot)
            self.assertEqual(old.count(),2)

if __name__=='__main__':
    unittest.main(verbosity=2)
