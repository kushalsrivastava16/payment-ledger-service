"""Reconciliation: prove the books are correct.

Three invariants must ALWAYS hold:
  1. Every account's cached balance == credits - debits in its ledger entries.
  2. Every transaction is balanced: total debits == total credits.
  3. The sum of all balances is 0 (money is only moved, never created or destroyed).

Run:  python -m app.reconcile     (exit code 1 if anything is wrong, handy for cron/CI)
"""
import json
import sys

from app.db import open_pool, transaction
from app.serialization import to_json

SIGNED_AMOUNT = "CASE WHEN e.direction = 'CREDIT' THEN e.amount ELSE -e.amount END"


def run_reconciliation() -> dict:
    with transaction() as conn:
        # REPEATABLE READ = all queries below see ONE consistent snapshot, even while
        # transfers keep running. Without it, a transfer committing between two queries
        # could show up as a false mismatch.
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")

        mismatched = conn.execute(
            f"""
            SELECT a.id, a.balance AS stored_balance,
                   COALESCE(SUM({SIGNED_AMOUNT}), 0)::bigint AS ledger_balance
            FROM accounts a
            LEFT JOIN ledger_entries e ON e.account_id = a.id
            GROUP BY a.id, a.balance
            HAVING a.balance <> COALESCE(SUM({SIGNED_AMOUNT}), 0)
            """
        ).fetchall()

        unbalanced = conn.execute(
            """
            SELECT transaction_id,
                   SUM(CASE WHEN direction = 'DEBIT'  THEN amount ELSE 0 END)::bigint AS debits,
                   SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE 0 END)::bigint AS credits
            FROM ledger_entries
            GROUP BY transaction_id
            HAVING SUM(CASE WHEN direction = 'DEBIT'  THEN amount ELSE 0 END)
                <> SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE 0 END)
            """
        ).fetchall()

        totals = conn.execute(
            "SELECT COUNT(*)::int AS accounts, COALESCE(SUM(balance), 0)::bigint AS total FROM accounts"
        ).fetchone()

        passed = not mismatched and not unbalanced and totals["total"] == 0
        conn.execute(
            "INSERT INTO reconciliation_runs "
            "(accounts_checked, mismatched_accounts, unbalanced_transactions, total_balance, passed) "
            "VALUES (%s, %s, %s, %s, %s)",
            (totals["accounts"], len(mismatched), len(unbalanced), totals["total"], passed),
        )

    return to_json({
        "passed": passed,
        "accounts_checked": totals["accounts"],
        "total_balance": totals["total"],
        "mismatched_accounts": mismatched,
        "unbalanced_transactions": unbalanced,
    })


if __name__ == "__main__":
    open_pool()
    report = run_reconciliation()
    print(json.dumps(report, indent=2))
    sys.exit(0 if report["passed"] else 1)
