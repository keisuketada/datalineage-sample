# datalineage-sample
Data Lineage sample.

バッチ処理とWeb APIで構成されたシステムのデータリネージを、[OpenLineage](https://openlineage.io/) のJobEventで定義し、[Marquez](https://marquezproject.ai/) で可視化するサンプルです。架空の1社分のデータから企業価値（EV）とEBITDAを計算し、APIで提供します。

| ファイル | 内容 |
| --- | --- |
| `pipeline.py` | データの正規化、EVとEBITDAの生成（SQLite） |
| `api.py` | 財務指標API（FastAPI） |
| `lineage.py` | 6つのJobEventの定義と送信 |
| `docker-compose.yml` | Marquez（API、Web UI、PostgreSQL） |

## 必要なもの

- Python 3.10以降
- Docker（Docker Compose v2）

## 実行手順

### 1. ライブラリをインストールする

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. リネージをMarquezに登録する

バッチやAPIを実行していなくても登録できます。

```bash
python lineage.py --dry-run   # 送信せずにイベントを表示
docker compose up -d          # Marquezを起動（APIの準備完了まで数十秒かかります）
python lineage.py             # Marquezに送信
```

次のURLでリネージのグラフを確認できます。

<http://localhost:3000/lineage/job/finance-demo/api.financial_metrics?isFull=true&depth=10>

![テーブルレベルのリネージ](images/marquez-table-lineage.png)

一覧画面のnamespaceは初期状態で`default`になっており、そのままでは何も表示されません。画面上部の`ns`で次のように切り替えてください。

| 画面 | namespace | 表示されるもの |
| --- | --- | --- |
| JOBS | `finance-demo` | 6つのJob |
| DATASETS | `https://example.com/finance-api` | APIレスポンス |
| DATASETS | `sqlite://finance-demo` | DBの5テーブル |
| DATASETS | `https://example.com/edinet`、`https://example.com/securities`、`https://example.com/fx` | 外部データソース |

ポートが使用中の場合は、環境変数で変更できます。

```bash
API_PORT=5050 API_ADMIN_PORT=5051 WEB_PORT=3001 docker compose up -d
MARQUEZ_URL=http://localhost:5050 python lineage.py
```

### 3. データを生成し、APIを呼び出す

```bash
python pipeline.py            # finance-demo.sqlite3を作成（既に存在する場合はエラー）
uvicorn api:app
```

別のターミナルから呼び出します。

```bash
curl "http://127.0.0.1:8000/companies/DEMO/financial-metrics?as_of=2026-12-21"
```

### 4. 片付ける

```bash
docker compose down -v        # Marquezの登録内容も削除
rm finance-demo.sqlite3
```

## カラムレベルのリネージについて

Marquez 0.51.1では、JobEventで登録したカラムの情報は保存されますが、Web UIのカラムレベルの画面と `/api/v1/column-lineage` には表示されません（関連: [MarquezProject/marquez#2843](https://github.com/MarquezProject/marquez/issues/2843)）。保存された内容は、データセットのバージョンAPIで確認できます。

```bash
curl "http://localhost:5000/api/v1/namespaces/https%3A%2F%2Fexample.com%2Ffinance-api/datasets/financial_metrics.response/versions"
```

同じ定義をRunEventとして送信すると、カラムレベルの画面にも表示されます。`lineage.py` の `events()` が返すJobEventの `job`、`inputs`、`outputs` を使ってRunEventを作成し、送信してください。ただし、実際には動かしていない処理が実行履歴に残るため、検証用の環境で試すことをおすすめします。

![カラムレベルのリネージ](images/marquez-column-lineage.png)
