package ledgerwatch

import org.scalatest.funsuite.AnyFunSuite

class RiskModelSpec extends AnyFunSuite {

  private def event(amount: Double, txnType: String, balBefore: Double, balAfter: Double): TxnEvent =
    TxnEvent("TX1", "ACC1", "ACC2", "Test Merchant", txnType, amount, balBefore, balAfter, new java.sql.Timestamp(0))

  test("a small ordinary payment scores low") {
    val e = event(12.50, "PAYMENT", 200.0, 187.50)
    val score = RiskModel.score(e, AccountWindow.empty)
    assert(score < 0.3)
    assert(RiskModel.decide(score) == "CLEAR")
  }

  test("a balance-draining round-number cash-out scores high") {
    val e = event(2500.0, "CASH_OUT", 2500.0, 0.0)
    val score = RiskModel.score(e, AccountWindow.empty)
    assert(score >= 0.7)
    assert(RiskModel.decide(score) == "STOP")
  }

  test("history of frequent cash-outs raises the score for a follow-on transaction") {
    val riskyHistory = AccountWindow(txnCount = 10, cashOutCount = 8, totalAmount = 500.0, maxAmount = 100.0, lastBalance = 50.0)
    val plainHistory = AccountWindow(txnCount = 10, cashOutCount = 1, totalAmount = 500.0, maxAmount = 100.0, lastBalance = 50.0)
    val e = event(60.0, "PAYMENT", 100.0, 40.0)
    assert(RiskModel.score(e, riskyHistory) > RiskModel.score(e, plainHistory))
  }

  test("decide() boundaries match documented thresholds") {
    assert(RiskModel.decide(0.74) == "HOLD")
    assert(RiskModel.decide(0.75) == "STOP")
    assert(RiskModel.decide(0.50) == "HOLD")
    assert(RiskModel.decide(0.49) == "CLEAR")
  }
}
