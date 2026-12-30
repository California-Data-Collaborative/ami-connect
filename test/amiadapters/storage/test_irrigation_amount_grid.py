import operator

from test.base_test_case import BaseTestCase
from test.integration.snowflake_postprocessor_behavior_test import (
    irrigation_amount_grid,
    modelled_irrigation_amount,
)


class TestIrrigationAmountGrid(BaseTestCase):
    """
    The behavior test compares the sink's row rule with the Snowflake function on a grid of
    values. This shows, without Snowflake, that the grid tells a changed rule from the rule.
    """

    def changed_results(self, **change):
        return sum(
            modelled_irrigation_amount(*row)
            != modelled_irrigation_amount(*row, **change)
            for row in irrigation_amount_grid()
        )

    def test_grid_notices_each_change_of_the_rule(self):
        for name, change in (
            ("2 times the baseline", {"times": 2}),
            ("baseline + 2", {"plus": 2}),
            ("above 3 times the baseline", {"reaches_times": operator.gt}),
            ("above baseline + 3", {"reaches_plus": operator.gt}),
            ("above the override", {"reaches_override": operator.gt}),
            ("cap of 1000", {"cap": 1000}),
        ):
            with self.subTest(name):
                self.assertGreater(self.changed_results(**change), 0)

    def test_no_values_can_notice_a_negative_reading_left_negative(self):
        # A spike needs at least 3 times a baseline taken as at least 0.1, which neither 0 nor
        # a negative reading reaches. The rows' totals are what a negative reading changes.
        self.assertEqual(0, self.changed_results(floor=None))
