import unittest
from oi20_live import Roster


class RosterTest(unittest.TestCase):
    def fresh(self, gen, keys, expiry=1000):
        return {"status": "FRESH", "generation": gen, "lease_until_ms": expiry,
                "symbols": keys}

    def test_rotates_without_fixed_count_and_keeps_unchanged_symbol(self):
        state = Roster()
        self.assertEqual(state.update(self.fresh(5, ["AUSDT", "BUSDT"]), 700),
                         ({"AUSDT", "BUSDT"}, set()))
        self.assertEqual(state.update(self.fresh(6, ["BUSDT", "CUSDT", "牛来USDT"]), 750),
                         ({"CUSDT", "牛来USDT"}, {"AUSDT"}))
        self.assertEqual(state.update(self.fresh(7, []), 800),
                         (set(), {"BUSDT", "CUSDT", "牛来USDT"}))

    def test_expiry_retains_watch_only_and_old_generation_cannot_rearm(self):
        state = Roster()
        state.update(self.fresh(9, ["AUSDT"]), 700)
        self.assertEqual(state.update({"status": "HELD"}, 800), (set(), set()))
        self.assertEqual(state.update({"status": "HELD"}, 1000), (set(), set()))
        self.assertEqual(state.expiry, 1000)
        self.assertEqual(state.live, {"AUSDT"})
        self.assertEqual(state.update(self.fresh(8, ["BUSDT"], 1100), 1050), (set(), set()))
        self.assertEqual(state.update(self.fresh(10, ["BUSDT"], 1200), 1050),
                         ({"BUSDT"}, {"AUSDT"}))

    def test_same_generation_change_is_not_adopted(self):
        state = Roster()
        state.update(self.fresh(9, ["AUSDT"]), 700)
        with self.assertRaisesRegex(ValueError, "generation"):
            state.update(self.fresh(9, ["BUSDT"]), 800)
