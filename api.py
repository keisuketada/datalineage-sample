from contextlib import closing
from datetime import date, datetime
from zoneinfo import ZoneInfo
import sqlite3

from fastapi import FastAPI, HTTPException
from pipeline import DB

app = FastAPI()


@app.get("/companies/{company_id}/financial-metrics")
def metrics(company_id: str, as_of: date | None = None):
    day = (as_of or datetime.now(ZoneInfo("Asia/Tokyo")).date()).isoformat()
    with closing(sqlite3.connect(DB)) as db:
        db.row_factory = sqlite3.Row
        # 日次EV、開示済みEBITDA、利用可能な最新レートを一度に取得
        row = db.execute("""
            WITH ev AS (
                SELECT * FROM daily_ev
                WHERE company_id = :id AND valuation_date <= :day
                ORDER BY valuation_date DESC LIMIT 1
            ), eb AS (
                SELECT * FROM period_ebitda
                WHERE company_id = :id AND disclosed_on <= :day
                ORDER BY period_end DESC, disclosed_on DESC,
                         document_id DESC LIMIT 1
            ), fx AS (
                SELECT * FROM fx_daily
                WHERE rate_date <= :day AND usd_jpy > 0
                ORDER BY rate_date DESC LIMIT 1
            )
            SELECT ev.company_id, ev.valuation_date, eb.period_end,
                   ev.document_id AS ev_document_id,
                   eb.document_id AS ebitda_document_id,
                   fx.rate_date AS fx_date, fx.usd_jpy,
                   ev.ev_jpy, ev.market_cap_jpy, eb.ebitda_jpy, eb.ebitda_usd
            FROM ev CROSS JOIN eb CROSS JOIN fx
        """, {"id": company_id, "day": day}).fetchone()

    if row is None:
        raise HTTPException(404, "Data not available")

    result = dict(row)
    result["ev_usd"] = result["ev_jpy"] / result["usd_jpy"]
    result["market_cap_usd"] = result["market_cap_jpy"] / result["usd_jpy"]
    return result
