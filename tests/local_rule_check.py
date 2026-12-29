"""Run the Silver validation rules on the sample data locally (SQLite, no Azure).

This mimics the checks in databricks/02_silver_notebook.py. It is not a pipeline run.
Usage: python tests/local_rule_check.py
"""
import ast
import re
import sqlite3
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
UPPER = {'status', 'gender', 'plan_type', 'specialty', 'encounter_type',
         'currency_code', 'frequency_code', 'abnormal_flag'}


def read(path):
    return (ROOT / path).read_text(encoding='utf-8')


# Take the rules straight from the notebook so the two cannot drift apart
tree = ast.parse(read('databricks/02_silver_notebook.py'))
rules = next(ast.literal_eval(n.value) for n in tree.body
             if isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') == 'tables')

db = sqlite3.connect(':memory:')
db.executescript(read('sql/01_create_source_tables.sql').replace('DEFAULT SYSUTCDATETIME()', ''))
db.executescript(re.sub(r"\bN'", "'", read('sql/02_insert_sample_data.sql').replace('dbo.', '')))

out = ['# Local validation results', '',
       'Silver rules applied to the sample data with `tests/local_rule_check.py` '
       '(SQLite on a local machine, not an Azure pipeline run).', '',
       '| Table | Rows | Valid | Rejected | Rejected IDs |', '|---|---|---|---|---|']
total = bad_total = 0
for table, (key, rule) in rules.items():
    cols = []
    for _, name, kind, *_ in db.execute(f'PRAGMA table_info({table})').fetchall():
        expr = name
        if 'char' in kind.lower():
            expr = f'TRIM({name})'
            if name in UPPER:
                expr = f'UPPER({expr})'
        cols.append(f'{expr} AS {name}')
    rule = rule.replace('CAST(ingestion_time AS DATE)', f"'{date.today()}'")
    rows = db.execute(f'''
        WITH c AS (SELECT {", ".join(cols)} FROM {table})
        SELECT {key},
               COALESCE({key} > 0 AND updated_at IS NOT NULL AND is_deleted IN (0, 1)
                        AND COUNT(*) OVER (PARTITION BY {key}) = 1, 0)
               AND (is_deleted = 1 OR COALESCE(({rule}), 0))
        FROM c ORDER BY {key}''').fetchall()
    bad = [str(k) for k, ok in rows if not ok]
    total += len(rows)
    bad_total += len(bad)
    out.append(f'| {table} | {len(rows)} | {len(rows) - len(bad)} | {len(bad)} | {", ".join(bad) or "-"} |')
out.append(f'| **Total** | **{total}** | **{total - bad_total}** | **{bad_total}** | |')

(ROOT / 'docs/local_validation_results.md').write_text('\n'.join(out) + '\n', encoding='utf-8')
print('\n'.join(out))
