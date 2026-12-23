from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
import sqlite3

DB = Path("finance-demo.sqlite3")


def build_demo():
    # 既存DBを誤って更新しないようにする。
    if DB.exists():
        raise FileExistsError(DB)

    with closing(sqlite3.connect(DB)) as db, db:
        # 外部データは架空のレコードで代用。
        db.executescript("""
        CREATE TEMP TABLE raw_edinet AS
        SELECT 'DEMO' AS company_id, 'DEMO-2026' AS document_id,
               '2025-04-01' AS period_start, '2026-03-31' AS period_end,
               '2026-06-20' AS disclosed_on,
               30000000000 AS borrowings_jpy, 10000000000 AS bonds_jpy,
               25000000000 AS cash_jpy, 24000000000 AS operating_profit_jpy,
               6000000000 AS da_jpy;

        CREATE TEMP TABLE raw_market AS
        SELECT 'DEMO' AS company_id, '2026-12-21' AS quote_date,
               2000 AS stock_price_jpy, 100000000 AS issued_shares,
               5000000 AS treasury_shares;

        CREATE TEMP TABLE raw_fx (rate_date TEXT, usd_jpy REAL);
        """)
        # 説明用に決算期間の全日を145円とする。
        start = date(2025, 4, 1)
        db.executemany("INSERT INTO raw_fx VALUES (?, ?)", [
            ((start + timedelta(days=i)).isoformat(), 145.0)
            for i in range(365)
        ] + [("2026-12-21", 150.0)])

        # 3つの収集・正規化Job
        db.executescript("""
        CREATE TABLE financials AS
        SELECT company_id, document_id, period_start, period_end, disclosed_on,
               borrowings_jpy + bonds_jpy AS debt_jpy,
               cash_jpy, operating_profit_jpy, da_jpy
        FROM raw_edinet;

        CREATE TABLE stocks AS SELECT * FROM raw_market;
        CREATE TABLE fx_daily AS SELECT * FROM raw_fx;

        -- EV生成Job：評価日までに開示された最新の有報を採用
        CREATE TABLE daily_ev AS
        WITH base AS (
            SELECT s.company_id, s.quote_date AS valuation_date,
                   f.document_id,
                   s.stock_price_jpy *
                       (s.issued_shares - s.treasury_shares) AS market_cap_jpy,
                   f.debt_jpy, f.cash_jpy,
                   ROW_NUMBER() OVER (
                       PARTITION BY s.company_id, s.quote_date
                       ORDER BY f.disclosed_on DESC, f.period_end DESC,
                                f.document_id DESC
                   ) AS rn
            FROM stocks s JOIN financials f
                ON s.company_id = f.company_id
               AND f.disclosed_on <= s.quote_date
        )
        SELECT company_id, valuation_date, document_id, market_cap_jpy,
               market_cap_jpy + debt_jpy - cash_jpy AS ev_jpy
        FROM base WHERE rn = 1;

        -- EBITDA生成Job：決算期間の平均レートでドル換算
        CREATE TABLE period_ebitda AS
        WITH base AS (
            SELECT f.company_id, f.document_id, f.period_start,
                   f.period_end, f.disclosed_on,
                   f.operating_profit_jpy + f.da_jpy AS ebitda_jpy,
                   (SELECT AVG(x.usd_jpy) FROM fx_daily x
                    WHERE x.rate_date BETWEEN f.period_start AND f.period_end)
                       AS average_usd_jpy
            FROM financials f
        )
        SELECT *, ebitda_jpy / average_usd_jpy AS ebitda_usd
        FROM base WHERE average_usd_jpy > 0;
        """)


if __name__ == "__main__":
    build_demo()
