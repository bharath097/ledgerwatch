package ledgerwatch

import java.sql.Timestamp

/** One scored or unscored transaction event, matching the JSON produced by generator/producer.py */
case class TxnEvent(
    txn_id: String,
    account_id: String,
    counterparty_id: String,
    merchant: String,
    txn_type: String,
    amount: Double,
    account_balance_before: Double,
    account_balance_after: Double,
    event_time: Timestamp
)

/** A scored event, ready to be written to Hive. */
case class ScoredTxn(
    txn_id: String,
    account_id: String,
    merchant: String,
    txn_type: String,
    amount: Double,
    risk_score: Double,
    decision: String,
    event_time: Timestamp,
    txn_date: String,
    region: String
)

/**
  * Rolling per-account behavior window, held in Spark's state store across
  * micro-batches via flatMapGroupsWithState. Deliberately small and
  * append-only cheap to update — this is the piece flagged in the field
  * notes as the first thing to redesign (RocksDB-backed state store,
  * TTL-based eviction) before this saw real traffic.
  */
case class AccountWindow(
    txnCount: Long,
    cashOutCount: Long,
    totalAmount: Double,
    maxAmount: Double,
    lastBalance: Double
) {
  def rollingUpdate(events: Iterator[TxnEvent]): AccountWindow = {
    events.foldLeft(this) { (acc, e) =>
      acc.copy(
        txnCount = acc.txnCount + 1,
        cashOutCount = acc.cashOutCount + (if (e.txn_type == "CASH_OUT") 1 else 0),
        totalAmount = acc.totalAmount + e.amount,
        maxAmount = math.max(acc.maxAmount, e.amount),
        lastBalance = e.account_balance_after
      )
    }
  }
}

object AccountWindow {
  def empty: AccountWindow = AccountWindow(0L, 0L, 0.0, 0.0, 0.0)
}
