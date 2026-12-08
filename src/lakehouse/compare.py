"""Independent Python oracle and comparisons with saved HW3 outputs."""
from collections import Counter, defaultdict
from itertools import combinations
from statistics import median
import csv
import importlib.util
import math
from .io import save_csv, save_json

def oracle(cfg):
    path = cfg.root/'reference/hw3/source/common.py'
    spec = importlib.util.spec_from_file_location('hw3_common', path)
    module = importlib.util.module_from_spec(spec)
    import sys
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    counts = Counter()
    original_pay = defaultdict(list)
    clean_pay = defaultdict(list)
    expected_events = Counter()
    quality_changes = []
    from datetime import date
    with cfg.source.open(encoding='utf-8') as f:
        for line in f:
            row, _ = module.parse_vacancy_line(line)
            if row is None or not module.is_devops_role(row):
                continue
            skills = sorted(module.parse_skills(row['key_skills']))
            old = module.salary_to_rub(row)
            # Independent implementation of the documented Silver policy.
            def num(s):
                try:
                    x = float(s.strip().replace(' ', '').replace(',', '.'))
                    return x if math.isfinite(x) and x > 0 else None
                except ValueError:
                    return None
            lo, hi = num(row['salary_from']), num(row['salary_to'])
            gross_known = row['gross'].strip().lower() in ('true','1','yes','да','false','0','no','нет','')
            cleaned = old
            if ((lo is not None and hi is not None and lo > hi) or not gross_known or
                (old is not None and not 10000 <= old <= 2000000)):
                cleaned = None
            try:
                valid_record = bool(row['source'].strip() and row['vacancy_id'].strip()) and date.fromisoformat(row['published_at']) <= date.fromisoformat(cfg.as_of)
            except ValueError:
                valid_record = False
            if cleaned != old or not valid_record:
                quality_changes.append({'vacancy_id': row['vacancy_id'], 'old_salary': old,
                                        'new_salary': cleaned, 'record_kept': valid_record})
            for k in (1, 2, 3):
                if valid_record:
                    expected_events[k] += math.comb(len(skills), k) if len(skills) >= k else 0
                for combo in combinations(skills, k):
                    key = (k, combo)
                    if valid_record:
                        counts[key] += 1
                    if old is not None:
                        original_pay[key].append(old)
                    if cleaned is not None and valid_record:
                        clean_pay[key].append(cleaned)
    save_csv(cfg.report/'quality-salary-changes.csv', quality_changes,
             ['vacancy_id','old_salary','new_salary','record_kept'])
    return counts, original_pay, clean_pay, expected_events

def compare(cfg, gold30, gold10):
    expected_counts, original_pay, clean_pay, expected_events = oracle(cfg)
    first = {(r['stack_size'], tuple(r['skills'])): r for r in gold30}
    second = {(r['stack_size'], tuple(r['skills'])): r for r in gold10}
    summary = {'gold_rows': len(first), 'oracle_mismatches': 0, 'hw3_frequency_mismatches': 0,
               'hw3_salary_mismatches': 0, 'hw3_salary_checked': 0, 'new_medians': 0,
               'unchanged_medians': 0, 'still_suppressed': 0, 'version_invariant_failures': 0}
    differences = []
    summary['frequency_totals'] = {}
    for k in (1,2,3):
        total = sum(r['vacancy_count'] for key,r in first.items() if key[0] == k)
        summary['frequency_totals'][k] = {'spark':total,'sum_binomial_per_vacancy':expected_events[k]}
        if total != expected_events[k]:
            raise AssertionError(f'Combination sum invariant failed for k={k}')
    for key in sorted(set(first) | set(second) | set(expected_counts)):
        a, b = first.get(key), second.get(key)
        values = clean_pay.get(key, [])
        m = median(values) if values else None
        valid = a is not None and b is not None
        if valid:
            valid = a['vacancy_count'] == b['vacancy_count'] == expected_counts[key] and a['salary_count'] == b['salary_count'] == len(values)
            for row, limit in ((a,30),(b,10)):
                desired = m if len(values) >= limit else None
                actual = row['median_salary']
                valid &= (desired is None and actual is None) or (desired is not None and actual is not None and math.isclose(desired,actual,abs_tol=1e-7))
        if not valid:
            summary['oracle_mismatches'] += 1
        if a is None or b is None or a['vacancy_count'] != b['vacancy_count'] or a['salary_count'] != b['salary_count']:
            summary['version_invariant_failures'] += 1
        if a is not None and b is not None:
            if a['median_salary'] is None and b['median_salary'] is not None:
                summary['new_medians'] += 1
                differences.append({'stack_size': key[0], 'combo': ';'.join(key[1]),
                    'salary_count': b['salary_count'], 'median_30': None, 'median_10': b['median_salary']})
            elif b['median_salary'] is None:
                summary['still_suppressed'] += 1
            else:
                summary['unchanged_medians'] += 1
    freq_results = []
    for k in (1,2,3):
        with (cfg.root/f'reference/hw3/results_v2/skills_{k}.csv').open(encoding='utf-8',newline='') as f:
            previous = {tuple(r['combo'].split(';')): int(r['frequency']) for r in csv.DictReader(f)}
        for combo in sorted(set(previous) | {key[1] for key in first if key[0] == k}):
            current = first.get((k,combo), {}).get('vacancy_count',0)
            old = previous.get(combo,0)
            if old != current:
                summary['hw3_frequency_mismatches'] += 1
                freq_results.append({'stack_size':k,'combo':';'.join(combo),'hw3':old,'spark':current})
        top = sorted((r for key,r in first.items() if key[0] == k), key=lambda r:(-r['vacancy_count'],tuple(r['skills'])))[:10]
        for threshold, rows_by_key in ((30,first),(10,second)):
            save_csv(cfg.report/f'top10/threshold-{threshold}-k{k}.csv',
                [dict(combo=';'.join(r['skills']), **{c: rows_by_key[(k,tuple(r['skills']))][c] for c in ['vacancy_count','salary_count','median_salary']}) for r in top],
                ['combo','vacancy_count','salary_count','median_salary'])
    old_dir = cfg.root/'reference/hw3/results_salary'
    comparisons = []
    with (old_dir/'single_skills.csv').open(encoding='utf-8',newline='') as f:
        saved = [(1,tuple([r['skill']]),int(r['freq']),float(r['median'])) for r in csv.DictReader(f)]
    with (old_dir/'final_table.csv').open(encoding='utf-8',newline='') as f:
        saved += [(len(r['combo'].split(';')),tuple(r['combo'].split(';')),int(r['combo_n']),float(r['combo_median'])) for r in csv.DictReader(f)]
    for k,combo,n,old_median in saved:
        values = original_pay.get((k,combo),[])
        calculated = median(values) if values else None
        # HW3 CSV stores medians rounded to whole roubles; the oracle stays exact.
        matches = len(values) == n and calculated is not None and abs(calculated-old_median) <= .5000001
        summary['hw3_salary_checked'] += 1
        summary['hw3_salary_mismatches'] += int(not matches)
        clean = clean_pay.get((k,combo),[])
        comparisons.append(dict(stack_size=k,combo=';'.join(combo),hw3_count=n,oracle_count=len(values),
             saved_hw3_median=old_median,exact_hw3_median=calculated,clean_salary_count=len(clean),
             clean_exact_median=median(clean) if clean else None,matches=matches))
    save_csv(cfg.report/'hw3-salary-comparison.csv',comparisons,list(comparisons[0]))
    save_csv(cfg.report/'hw3-frequency-diff.csv',freq_results,['stack_size','combo','hw3','spark'])
    save_csv(cfg.report/'version-diff.csv',differences,['stack_size','combo','salary_count','median_30','median_10'])
    save_json(cfg.report/'comparison.json',summary)
    if any(summary[x] for x in ['oracle_mismatches','hw3_frequency_mismatches','hw3_salary_mismatches','version_invariant_failures']):
        raise AssertionError(f'Comparison failed: {summary}')
    return summary
