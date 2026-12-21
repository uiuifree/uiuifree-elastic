# uiuifree-elastic

[![crates.io](https://img.shields.io/crates/v/uiuifree-elastic.svg)](https://crates.io/crates/uiuifree-elastic)
[![docs.rs](https://docs.rs/uiuifree-elastic/badge.svg)](https://docs.rs/uiuifree-elastic)

Elasticsearch の検索・取得・登録・インデックス操作を短く書けるようにした、[`elasticsearch`](https://crates.io/crates/elasticsearch) クレートの薄いラッパーです。

- `ElasticApi` から、操作の種類ごとの API（`search`・`index`・`get`・`indices` など）を取り出して使う
- 検索の条件は [`elastic-query-builder`](https://crates.io/crates/elastic-query-builder) で組み、検索の応答は [`elastic-parser`](https://crates.io/crates/elastic-parser) の型で受け取る（どちらもこの crate から `uiuifree_elastic::elastic_query_builder` などで使える）
- エラーは `ElasticError` の 1 つの型にまとまる

Elasticsearch 8.19 で動作を確かめています。

## 導入

```toml
[dependencies]
uiuifree-elastic = "0.3"
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

## 接続

```rust
use uiuifree_elastic::{el_client, el_single_node, ElasticApi};

// 環境変数 ELASTIC_HOST の接続先につなぐ（カレントディレクトリの .env も読む）。
// 無ければ http://localhost:9200
let api = ElasticApi::new(el_client()?);

// URL を直に指定する
let api = ElasticApi::new(el_single_node("http://localhost:9200"));
```

## 使い方

```rust
use serde::{Deserialize, Serialize};
use serde_json::json;
use uiuifree_elastic::elastic_query_builder::query::match_query::MatchQuery;
use uiuifree_elastic::elastic_query_builder::QueryBuilder;
use uiuifree_elastic::{el_client, ElasticApi};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Item {
    name: String,
}

#[tokio::main]
async fn main() -> Result<(), uiuifree_elastic::error::ElasticError> {
    let api = ElasticApi::new(el_client()?);

    // インデックスを作り直す（あれば消してから作る）
    api.indices()
        .recreate("items", json!({"mappings": {"properties": {"name": {"type": "keyword"}}}}))
        .await?;

    // ID を指定して登録する。最後の true で、返る前に検索へ反映させる
    api.index().doc("items", "1", Item { name: "apple".into() }, true).await?;
    api.index().doc("items", "2", Item { name: "banana".into() }, true).await?;

    // ID で取得する
    let item: Item = api.get().source("items", "1").await?;

    // 部分更新する
    api.update().doc("items", "2", json!({"name": "cherry"}), true).await?;

    // 検索する
    let mut query = QueryBuilder::new();
    query.set_query(MatchQuery::new("name", "apple"));
    if let Some(res) = api.search().search::<Item>(&["items"], &query).await? {
        println!("{} 件: {:?}", res.total_value(), res.sources());
    }

    // 先頭の 1 件だけ取る
    let hit = api.search().first_search::<Item>("items", query).await?;

    // 条件に合うものを消す
    let mut query = QueryBuilder::new();
    query.set_query(MatchQuery::new("name", "cherry"));
    api.delete_by_query().index("items", &query, true).await?;

    Ok(())
}
```

### たくさん取る（スクロール）

`QueryBuilder` にスクロールの保持時間を入れて検索し、応答の `_scroll_id` で続きを取ります。

```rust
let mut query = QueryBuilder::new();
query.set_size(1000);
query.set_scroll("1m");
let mut res = api.search().search::<Item>(&["items"], &query).await?;
while let Some(page) = res {
    if page.sources().is_empty() {
        break;
    }
    // page.sources() を使う
    let Some(scroll_id) = page._scroll_id.clone() else { break };
    res = api.search().scroll::<Item>(&scroll_id, "1m").await?;
}
```

### 一括で登録する

```rust
// ID を自動で付けて登録する
api.bulk().insert_index("items", vec![Item { name: "a".into() }, Item { name: "b".into() }]).await?;

// 操作の行と本文の行を交互に並べて _bulk に送る。一部の失敗は応答の errors で確かめる
let res = api.bulk().bulk(vec![
    json!({"create": {"_index": "items", "_id": "10"}}),
    json!({"name": "d"}),
], true).await?;
assert_eq!(res["errors"], false);
```

### インデックス・エイリアス・テンプレート・ILM

| やること | 呼ぶもの |
|---|---|
| インデックスを作る・消す・あるか確かめる | `indices().create` / `delete` / `exists` / `recreate` |
| 検索に反映させる | `indices().refresh` |
| エイリアスを付け替える・確かめる | `indices().update_alias` / `get_alias` / `exist_alias` |
| インデックステンプレートを置く・確かめる | `indices().put_index_template` / `exists_index_template` |
| ILM のポリシーを置く | `ilm().put_lifecycle` |
| 条件に合うものを更新する | `update_by_query().index` |

それぞれの API がどの場合にどのエラーを返すかは [docs.rs](https://docs.rs/uiuifree-elastic) に書いています。

## 気をつけること

- `get().doc()` は Elasticsearch 8 以降では使えません（応答に `_type` が無いため `ElasticError::JsonParse` になる）。ドキュメントの中身は `get().source()` で取ります
- `search()` のスクロールと `scroll()`・`first_search()` は、送れなかったときに `Err` ではなく `Ok(None)` を返します

## ライセンス

MIT
