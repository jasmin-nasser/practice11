"""Three additional Practice 6 edge-case tests."""
import math
import unittest

from optimizer import ColumnStats, TableStats, Predicate, CostParameters
from student import (
    estimate_range_selectivity,
    combine_predicate_selectivities,
    estimate_candidate_costs,
)


class ExtraPractice6Tests(unittest.TestCase):
    def make_table(self, rows=100):
        stats = ColumnStats(
            null_frac=0.1,
            n_distinct=11,
            most_common={50: 0.2},
            histogram_bounds=(0, 50, 100),
        )
        return TableStats(
            rows=rows, pages=10 if rows else 0,
            columns={"price": stats},
            indexed_columns=frozenset({"price"}),
        )

    def test_inclusive_equal_bounds_use_equality_mcv(self):
        table = self.make_table()
        predicates = [Predicate("price", ">=", 50), Predicate("price", "<=", 50)]
        self.assertAlmostEqual(combine_predicate_selectivities(table, predicates), 0.2)

    def test_nonfinite_histogram_boundary_rejected(self):
        with self.assertRaises(ValueError):
            ColumnStats(null_frac=0.0, n_distinct=2,
                        histogram_bounds=(0.0, math.inf))

    def test_empty_table_has_zero_cost_sequential_scan(self):
        table = self.make_table(rows=0)
        plans = estimate_candidate_costs(
            table, [Predicate("price", ">", 10)], CostParameters()
        )
        self.assertEqual(plans[0].kind, "SeqScan")
        self.assertEqual(plans[0].estimated_rows, 0)
        self.assertEqual(plans[0].estimated_cost, 0.0)


if __name__ == "__main__":
    unittest.main()
