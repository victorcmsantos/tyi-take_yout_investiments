import unittest
from datetime import date

from app.services import staking


class StakingAccrualTest(unittest.TestCase):
    # Posicao real usada pra calibrar o modelo: ETH em staking no Mercado Bitcoin,
    # conferida no app da corretora em 28/08/2026.
    PRINCIPAL = 1.02150757
    APY = 0.022546855175165498
    ANCHOR_QTY = 0.03313329
    ANCHOR_AT = date(2026, 8, 28)

    def _reward(self, as_of):
        return staking.accrued_reward(
            self.PRINCIPAL, self.APY, self.ANCHOR_QTY, self.ANCHOR_AT, as_of=as_of
        )

    def test_reward_on_anchor_date_matches_observed_value(self):
        # Na data da ancora o modelo nao pode inventar nada: devolve o valor real.
        self.assertAlmostEqual(self._reward(self.ANCHOR_AT), self.ANCHOR_QTY, places=12)

    def test_reward_grows_linearly_after_anchor(self):
        one_year = self._reward(date(2027, 8, 28)) - self.ANCHOR_QTY
        self.assertAlmostEqual(one_year, self.PRINCIPAL * self.APY, places=6)

    def test_reward_never_goes_backwards_before_anchor(self):
        self.assertEqual(self._reward(date(2025, 1, 1)), self.ANCHOR_QTY)

    def test_zero_apy_or_principal_keeps_anchor(self):
        self.assertEqual(
            staking.accrued_reward(self.PRINCIPAL, 0.0, self.ANCHOR_QTY, self.ANCHOR_AT,
                                   as_of=date(2027, 1, 1)),
            self.ANCHOR_QTY,
        )
        self.assertEqual(
            staking.accrued_reward(0.0, self.APY, self.ANCHOR_QTY, self.ANCHOR_AT,
                                   as_of=date(2027, 1, 1)),
            self.ANCHOR_QTY,
        )

    def test_missing_anchor_date_is_tolerated(self):
        self.assertEqual(
            staking.accrued_reward(self.PRINCIPAL, self.APY, self.ANCHOR_QTY, None),
            self.ANCHOR_QTY,
        )

    def test_accepts_string_dates(self):
        self.assertAlmostEqual(
            staking.accrued_reward(self.PRINCIPAL, self.APY, self.ANCHOR_QTY, "2026-08-28",
                                   as_of="2027-08-28"),
            self.ANCHOR_QTY + self.PRINCIPAL * self.APY,
            places=6,
        )

    def test_derive_apy_round_trips_the_projection(self):
        # A reconciliacao re-deriva a taxa a partir de duas ancoras; projetar e
        # re-derivar precisa devolver a mesma taxa.
        horizon = date(2027, 2, 28)
        delta = self._reward(horizon) - self.ANCHOR_QTY
        derived = staking.derive_apy(self.PRINCIPAL, delta, (horizon - self.ANCHOR_AT).days)
        self.assertAlmostEqual(derived, self.APY, places=9)

    def test_derive_apy_guards_against_bad_input(self):
        self.assertIsNone(staking.derive_apy(0, 1.0, 30))
        self.assertIsNone(staking.derive_apy(100, 1.0, 0))

    def test_get_staking_rewards_without_portfolios_is_empty(self):
        self.assertEqual(staking.get_staking_rewards([]), {})


if __name__ == "__main__":
    unittest.main()
