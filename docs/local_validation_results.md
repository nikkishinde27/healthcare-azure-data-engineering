# Local validation results

Silver rules applied to the sample data with `tests/local_rule_check.py` (SQLite on a local machine, not an Azure pipeline run).

| Table | Rows | Valid | Rejected | Rejected IDs |
|---|---|---|---|---|
| hospitals | 30 | 29 | 1 | 1027 |
| departments | 30 | 28 | 2 | 2027, 2030 |
| providers | 30 | 28 | 2 | 3027, 3030 |
| patients | 30 | 28 | 2 | 4027, 4029 |
| insurance_plans | 30 | 29 | 1 | 5028 |
| appointments | 30 | 29 | 1 | 6027 |
| encounters | 30 | 29 | 1 | 7027 |
| claims | 30 | 27 | 3 | 8027, 8028, 8029 |
| prescriptions | 30 | 28 | 2 | 9027, 9028 |
| lab_results | 30 | 29 | 1 | 10027 |
| **Total** | **300** | **284** | **16** | |
