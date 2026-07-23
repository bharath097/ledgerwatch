package ledgerwatch

/**
  * Rule-based risk model, intentionally simple.
  *
  * A production version would call out to a trained gradient-boosted
  * model (already noted in field notes / README). This version scores
  * on interpretable signals so the logic is auditable end to end —
  * a reasonable starting point for a fraud pipeline, since risk teams
  * generally want to be able to explain a flagged transaction, not
  * just trust a black box.
  */
object RiskModel {

  def score(e: TxnEvent, history: AccountWindow): Double = {
    var s = 0.0

    // Signal 1: cash-outs and transfers carry more inherent risk
    if (e.txn_type == "CASH_OUT" || e.txn_type == "TRANSFER") s += 0.25

    // Signal 2: large, round amounts are disproportionately fraudulent
    if (e.amount >= 500 && e.amount % 100 < 1.0) s += 0.20

    // Signal 3: this transaction drains the account
    if (e.account_balance_after <= 0.01 && e.account_balance_before > 0) s += 0.25

    // Signal 4: this account has an unusually high cash-out ratio so far
    val cashOutRatio = if (history.txnCount > 0) history.cashOutCount.toDouble / history.txnCount else 0.0
    if (history.txnCount >= 5 && cashOutRatio > 0.6) s += 0.15

    // Signal 5: amount is a large multiple of this account's typical transaction
    val avgAmount = if (history.txnCount > 0) history.totalAmount / history.txnCount else e.amount
    if (avgAmount > 0 && e.amount > avgAmount * 6) s += 0.15

    math.min(s, 1.0)
  }

  def decide(score: Double): String =
    if (score >= 0.75) "STOP"
    else if (score >= 0.5) "HOLD"
    else "CLEAR"
}
