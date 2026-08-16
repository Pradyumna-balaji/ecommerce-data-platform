"""
Standalone Data Quality checks using Great Expectations style logic
(Can be called from Airflow or Spark jobs)
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

class DataQualityChecker:
    def __init__(self, df: DataFrame, table_name: str):
        self.df = df
        self.table_name = table_name
        self.results = []

    def expect_row_count_between(self, min_rows: int, max_rows: int = None):
        count = self.df.count()
        passed = count >= min_rows and (max_rows is None or count <= max_rows)
        self.results.append({
            "check": "row_count_between",
            "expected": f"{min_rows} - {max_rows or '∞'}",
            "actual": count,
            "passed": passed
        })
        return self

    def expect_column_values_not_null(self, column: str, threshold: float = 0.95):
        total = self.df.count()
        non_null = self.df.filter(F.col(column).isNotNull()).count()
        ratio = non_null / total if total > 0 else 0
        passed = ratio >= threshold
        self.results.append({
            "check": f"not_null_{column}",
            "expected": f">= {threshold*100}%",
            "actual": f"{ratio*100:.2f}%",
            "passed": passed
        })
        return self

    def expect_column_values_unique(self, column: str):
        total = self.df.count()
        distinct = self.df.select(column).distinct().count()
        passed = total == distinct
        self.results.append({
            "check": f"unique_{column}",
            "expected": "100% unique",
            "actual": f"{distinct}/{total}",
            "passed": passed
        })
        return self

    def expect_column_values_in_set(self, column: str, allowed: list):
        invalid = self.df.filter(~F.col(column).isin(allowed)).count()
        passed = invalid == 0
        self.results.append({
            "check": f"values_in_set_{column}",
            "expected": str(allowed),
            "actual": f"{invalid} invalid rows",
            "passed": passed
        })
        return self

    def expect_column_mean_between(self, column: str, min_val: float, max_val: float):
        mean_val = self.df.agg(F.mean(column)).collect()[0][0]
        passed = mean_val is not None and min_val <= mean_val <= max_val
        self.results.append({
            "check": f"mean_{column}",
            "expected": f"{min_val} - {max_val}",
            "actual": mean_val,
            "passed": passed
        })
        return self

    def run_all(self) -> bool:
        print(f"\n{'='*50}")
        print(f"Data Quality Report → {self.table_name}")
        print(f"{'='*50}")
        all_passed = True
        for r in self.results:
            status = "✅ PASS" if r["passed"] else "❌ FAIL"
            print(f"{status} | {r['check']}: expected={r['expected']} | actual={r['actual']}")
            if not r["passed"]:
                all_passed = False
        print(f"{'='*50}\n")
        return all_passed
