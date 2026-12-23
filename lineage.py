import argparse
import os
from datetime import datetime, timezone

from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import Job, JobEvent, InputDataset, OutputDataset
from openlineage.client.facet_v2 import column_lineage_dataset as cl
from openlineage.client.facet_v2 import schema_dataset as sd
from openlineage.client.facet_v2 import documentation_job as dj
from openlineage.client.serde import Serde

PRODUCER = "https://example.com/finance-demo"
DB = "sqlite://finance-demo"
EDINET = ("https://example.com/edinet", "annual_report")
MARKET = ("https://example.com/securities", "stock_snapshot")
FX = ("https://example.com/fx", "daily_rates")
FIN, STOCK, RATE = [(DB, name) for name in ("financials", "stocks", "fx_daily")]
EV, EBITDA = [(DB, name) for name in ("daily_ev", "period_ebitda")]
RESPONSE = ("https://example.com/finance-api", "financial_metrics.response")

# デモの各データセットのスキーマ。名前の組を全Jobで共有する。
FIN_KEYS = "company_id document_id period_start period_end disclosed_on".split()
STOCK_FIELDS = "company_id quote_date stock_price_jpy issued_shares treasury_shares".split()
RATE_FIELDS = ["rate_date", "usd_jpy"]
FIN_VALUES = ["cash_jpy", "operating_profit_jpy", "da_jpy"]
EV_FIELDS = "company_id valuation_date document_id market_cap_jpy ev_jpy".split()
EBITDA_FIELDS = FIN_KEYS + ["ebitda_jpy", "average_usd_jpy", "ebitda_usd"]
RESPONSE_FIELDS = (
    "company_id valuation_date period_end ev_document_id ebitda_document_id "
    "fx_date usd_jpy ev_jpy market_cap_jpy ebitda_jpy ebitda_usd ev_usd market_cap_usd"
).split()
SCHEMAS = {
    EDINET: FIN_KEYS + ["borrowings_jpy", "bonds_jpy"] + FIN_VALUES,
    MARKET: STOCK_FIELDS, FX: RATE_FIELDS,
    FIN: FIN_KEYS + ["debt_jpy"] + FIN_VALUES,
    STOCK: STOCK_FIELDS, RATE: RATE_FIELDS,
    EV: EV_FIELDS, EBITDA: EBITDA_FIELDS, RESPONSE: RESPONSE_FIELDS,
}


def schema(dataset):
    def field_type(name):
        if name in {"usd_jpy", "average_usd_jpy"} or name.endswith("_usd"):
            return "DOUBLE"
        if name.endswith(("_jpy", "_shares")):
            return "BIGINT"
        return "STRING"

    return sd.SchemaDatasetFacet(
        fields=[sd.SchemaDatasetFacetFields(name=c, type=field_type(c))
                for c in SCHEMAS[dataset]],
        producer=PRODUCER,
    )


def source(dataset, column, subtype="IDENTITY", kind="DIRECT", description=None):
    return cl.InputField(
        namespace=dataset[0], name=dataset[1], field=column,
        transformations=[cl.Transformation(
            type=kind, subtype=subtype, description=description
        )],
    )


def copy_field(dataset, column):
    return cl.Fields(inputFields=[source(dataset, column)])


def copy_fields(dataset, columns):
    return {c: copy_field(dataset, c) for c in columns}


def calculation(*refs, formula, subtype="TRANSFORMATION"):
    return cl.Fields(inputFields=[
        source(ds, c, subtype=subtype, description=formula) for ds, c in refs
    ])


def indirect(dataset, column, subtype):
    return source(dataset, column, subtype=subtype, kind="INDIRECT")


def job_event(name, inputs, output, fields, description, dependencies=()):
    return JobEvent(
        eventTime=datetime.now(timezone.utc).isoformat(),
        producer=PRODUCER,
        job=Job(namespace="finance-demo", name=name, facets={
            "documentation": dj.DocumentationJobFacet(
                description=description, producer=PRODUCER
            ),
        }),
        inputs=[InputDataset(*ds, facets={"schema": schema(ds)}) for ds in inputs],
        outputs=[OutputDataset(*output, facets={
            "schema": schema(output),
            "columnLineage": cl.ColumnLineageDatasetFacet(
                fields=fields, dataset=list(dependencies), producer=PRODUCER
            ),
        })],
    )


def events():
    # 1〜3. 外部ソース → 正規化テーブル
    yield job_event("ingest.financials", [EDINET], FIN, {
        **copy_fields(EDINET, FIN_KEYS + FIN_VALUES),
        "debt_jpy": calculation(
            (EDINET, "borrowings_jpy"), (EDINET, "bonds_jpy"),
            formula="borrowings_jpy + bonds_jpy",
        ),
    }, "有報から財務情報を抽出・正規化する")
    yield job_event("ingest.stocks", [MARKET], STOCK,
                    copy_fields(MARKET, STOCK_FIELDS), "証券情報を取り込む")
    yield job_event("ingest.fx", [FX], RATE,
                    copy_fields(FX, RATE_FIELDS), "日次の円/ドルレートを取り込む")

    # 4. EV生成：同じJob内の計算なので元の入力カラムまで示す。
    shares = [(STOCK, c) for c in
              ("stock_price_jpy", "issued_shares", "treasury_shares")]
    yield job_event("build.daily_ev", [FIN, STOCK], EV, {
        "company_id": copy_field(STOCK, "company_id"),
        "valuation_date": copy_field(STOCK, "quote_date"),
        "document_id": copy_field(FIN, "document_id"),
        "market_cap_jpy": calculation(
            *shares, formula="stock_price_jpy * (issued_shares - treasury_shares)"
        ),
        "ev_jpy": calculation(
            *shares, (FIN, "debt_jpy"), (FIN, "cash_jpy"),
            formula="market_cap_jpy + debt_jpy - cash_jpy",
        ),
    }, "評価日時点で開示済みの最新財務情報を使用する", [
        indirect(STOCK, "company_id", "JOIN"),
        indirect(FIN, "company_id", "JOIN"),
        indirect(FIN, "disclosed_on", "FILTER"),
        indirect(STOCK, "quote_date", "FILTER"),
        indirect(FIN, "disclosed_on", "SORT"),
        indirect(FIN, "period_end", "SORT"),
        indirect(FIN, "document_id", "SORT"),
    ])

    # 5. EBITDA生成：ドル換算には決算期間の平均レートを使う。
    profits = [(FIN, "operating_profit_jpy"), (FIN, "da_jpy")]
    yield job_event("build.period_ebitda", [FIN, RATE], EBITDA, {
        **copy_fields(FIN, FIN_KEYS),
        "ebitda_jpy": calculation(*profits, formula="operating_profit_jpy + da_jpy"),
        "average_usd_jpy": calculation(
            (RATE, "usd_jpy"), formula="AVG(usd_jpy)", subtype="AGGREGATION"
        ),
        "ebitda_usd": calculation(
            *profits, (RATE, "usd_jpy"),
            formula="(operating_profit_jpy + da_jpy) / AVG(usd_jpy)",
        ),
    }, "対象決算期間の平均レートでドル換算する", [
        indirect(FIN, "period_start", "FILTER"),
        indirect(FIN, "period_end", "FILTER"),
        indirect(RATE, "rate_date", "FILTER"),
        indirect(RATE, "usd_jpy", "FILTER"),
    ])

    # 6. API：このレスポンスも論理的なDatasetとして登録する。
    yield job_event("api.financial_metrics", [EV, EBITDA, RATE], RESPONSE, {
        **copy_fields(EV, ["company_id", "valuation_date", "ev_jpy", "market_cap_jpy"]),
        **copy_fields(EBITDA, ["period_end", "ebitda_jpy", "ebitda_usd"]),
        "ev_document_id": copy_field(EV, "document_id"),
        "ebitda_document_id": copy_field(EBITDA, "document_id"),
        "fx_date": copy_field(RATE, "rate_date"),
        "usd_jpy": copy_field(RATE, "usd_jpy"),
        "ev_usd": calculation(
            (EV, "ev_jpy"), (RATE, "usd_jpy"), formula="ev_jpy / usd_jpy"
        ),
        "market_cap_usd": calculation(
            (EV, "market_cap_jpy"), (RATE, "usd_jpy"),
            formula="market_cap_jpy / usd_jpy",
        ),
    }, "EVと時価総額はリクエスト日時点のレートで換算する", [
        indirect(EV, "company_id", "FILTER"),
        indirect(EBITDA, "company_id", "FILTER"),
        indirect(EV, "valuation_date", "FILTER"),
        indirect(EBITDA, "disclosed_on", "FILTER"),
        indirect(EBITDA, "period_end", "SORT"),
        indirect(EBITDA, "disclosed_on", "SORT"),
        indirect(EBITDA, "document_id", "SORT"),
        indirect(EV, "valuation_date", "SORT"),
        indirect(RATE, "rate_date", "FILTER"),
        indirect(RATE, "rate_date", "SORT"),
        indirect(RATE, "usd_jpy", "FILTER"),
    ])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.dry_run:
        for event in events():
            print(Serde.to_json(event))
    else:
        client = OpenLineageClient(config={"transport": {
            "type": "http",
            "url": os.environ.get("MARQUEZ_URL", "http://localhost:5000"),
        }})
        for event in events():
            client.emit(event)
