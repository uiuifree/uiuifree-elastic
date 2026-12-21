//! 実際の Elasticsearch に対するテスト。
//! 接続先は環境変数 `ELASTIC_HOST`（未設定なら http://localhost:9200）。
//! テストごとに別のインデックスを使うので、並列に実行してよい。

use crate::{item, Item};
use elastic_query_builder::query::match_query::MatchQuery;
use elastic_query_builder::QueryBuilder;
use serde_json::{json, Value};
use uiuifree_elastic::error::ElasticError;
use uiuifree_elastic::{el_client, DeleteApi, ElasticApi};

fn api() -> ElasticApi {
    ElasticApi::new(el_client().unwrap())
}

fn mappings() -> Value {
    json!({
        "mappings": {
            "properties": {
                "name": {"type": "keyword"},
                "created_at": {"type": "date"}
            }
        }
    })
}

/// テスト用のインデックスを作り直す
async fn fresh_index(index: &str) -> ElasticApi {
    let api = api();
    assert!(api.indices().recreate(index, mappings()).await.unwrap());
    api
}

/// 指定した名前のドキュメントを `refresh` 付きで入れたインデックスを用意する
async fn index_with(index: &str, names: &[&str]) -> ElasticApi {
    let api = fresh_index(index).await;
    for (i, name) in names.iter().enumerate() {
        api.index()
            .doc(index, &i.to_string(), item(name), true)
            .await
            .unwrap();
    }
    api
}

fn match_name(name: &str) -> QueryBuilder {
    let mut builder = QueryBuilder::new();
    builder.set_query(MatchQuery::new("name", name));
    builder
}

#[tokio::test]
async fn indices_create_exists_delete() {
    let index = "uiuifree_elastic_test_indices";
    let api = api();
    let _ = api.indices().delete(index).await;

    assert!(matches!(
        api.indices().exists(index).await,
        Err(ElasticError::NotFound(name)) if name == index
    ));
    // 無い状態からの作り直しは、削除を飛ばして作るだけ
    assert!(api.indices().recreate(index, mappings()).await.unwrap());
    api.indices().exists(index).await.unwrap();
    // 既にあるインデックスは作れない
    assert!(!api.indices().create(index, mappings()).await.unwrap());

    let refresh = api.indices().refresh(index).await.unwrap();
    assert_eq!(refresh._shards.unwrap().failed, Some(0));

    assert!(api.indices().delete(index).await.unwrap());
    assert!(!api.indices().delete(index).await.unwrap());
    assert!(matches!(
        api.indices().refresh(index).await,
        Err(ElasticError::Status(404, _))
    ));
}

#[tokio::test]
async fn aliases() {
    let index = "uiuifree_elastic_test_alias";
    let alias = "uiuifree_elastic_test_alias_name";
    let api = fresh_index(index).await;

    assert!(matches!(
        api.indices().exist_alias(&[alias]).await,
        Err(ElasticError::NotFound(_))
    ));
    let res = api
        .indices()
        .update_alias(json!({"actions": [{"add": {"index": index, "alias": alias}}]}))
        .await
        .unwrap();
    assert_eq!(res["acknowledged"], true);

    api.indices().exist_alias(&[alias]).await.unwrap();
    let aliases = api.indices().get_alias(&[index]).await.unwrap();
    assert!(aliases[index]["aliases"][alias].is_object(), "{aliases}");

    assert!(matches!(
        api.indices().get_alias(&["uiuifree_elastic_test_missing"]).await,
        Err(ElasticError::NotFound(name)) if name == "uiuifree_elastic_test_missing"
    ));
    assert!(matches!(
        api.indices().update_alias(json!({"actions": []})).await,
        Err(ElasticError::Status(400, _))
    ));
}

#[tokio::test]
async fn index_templates() {
    let name = "uiuifree_elastic_test_template";
    let api = api();
    let created = api
        .indices()
        .put_index_template(
            name,
            json!({
                "index_patterns": ["uiuifree_elastic_test_template_*"],
                "template": {"settings": {"number_of_shards": 1}}
            }),
        )
        .await
        .unwrap();
    assert!(created);
    assert!(api
        .indices()
        .exists_index_template::<()>(name)
        .await
        .unwrap());
    assert!(!api
        .indices()
        .exists_index_template::<()>("uiuifree_elastic_test_missing")
        .await
        .unwrap());
}

#[tokio::test]
async fn index_and_get() {
    let index = "uiuifree_elastic_test_get";
    let api = fresh_index(index).await;

    api.index()
        .doc(index, "1", item("one"), true)
        .await
        .unwrap();
    api.index().create(index, item("two"), false).await.unwrap();

    assert_eq!(
        api.get().source::<Item>(index, "1").await.unwrap(),
        item("one")
    );
    assert!(matches!(
        api.get().source::<Item>(index, "missing").await,
        Err(ElasticError::Status(404, _))
    ));

    // マッピングと合わない値は書き込めない
    let conflict = api
        .index()
        .doc(index, "2", json!({"created_at": "not a date"}), true)
        .await;
    assert!(matches!(conflict, Err(ElasticError::Response(body)) if body.contains("created_at")));
    let conflict = api
        .index()
        .create(index, json!({"created_at": "not a date"}), true)
        .await;
    assert!(matches!(conflict, Err(ElasticError::Response(_))));

    let res = DeleteApi::new(&api).doc(index, "1").await.unwrap();
    assert_eq!(res.status_code(), 200);
}

#[tokio::test]
async fn update_doc() {
    let index = "uiuifree_elastic_test_update";
    let api = index_with(index, &["before"]).await;

    api.update()
        .doc(index, "0", json!({"name": "after"}), true)
        .await
        .unwrap();
    assert_eq!(
        api.get().source::<Item>(index, "0").await.unwrap(),
        item("after")
    );

    assert!(matches!(
        api.update().doc(index, "missing", json!({"name": "x"}), false).await,
        Err(ElasticError::NotFound(message)) if message == "not found entity: missing"
    ));
    assert!(matches!(
        api.update()
            .doc(index, "0", json!({"created_at": "not a date"}), false)
            .await,
        Err(ElasticError::Response(body)) if body.contains("created_at")
    ));
}

#[tokio::test]
async fn bulk_requests() {
    let index = "uiuifree_elastic_test_bulk";
    let api = fresh_index(index).await;

    let res = api
        .bulk()
        .bulk(
            vec![
                json!({"create": {"_index": index, "_id": "1"}}),
                json!({"name": "one"}),
                json!({"create": {"_index": index, "_id": "2"}}),
                json!({"name": "two"}),
            ],
            true,
        )
        .await
        .unwrap();
    assert_eq!(res["errors"], false);
    // 中身の無い一括処理は Elasticsearch が 400 を返す
    assert!(matches!(
        api.bulk().bulk(Vec::<Value>::new(), false).await,
        Err(ElasticError::Status(400, _))
    ));

    let res = api
        .bulk()
        .insert_index(index, vec![&item("three"), &item("four")])
        .await
        .unwrap();
    assert_eq!(res.status_code(), 200);

    api.bulk()
        .insert_index_by_id(index, "5", item("five"), false)
        .await
        .unwrap();
    api.bulk()
        .insert_index_by_id(index, "6", item("six"), true)
        .await
        .unwrap();

    let found = api
        .search()
        .search::<Item>(&[index], &QueryBuilder::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.total_value(), 6);
}

#[tokio::test]
async fn search_and_scroll() {
    let index = "uiuifree_elastic_test_search";
    let api = index_with(index, &["a", "b", "c"]).await;

    let res = api
        .search()
        .search::<Item>(&[index], &match_name("b"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res.sources(), vec![&item("b")]);

    let mut builder = QueryBuilder::new();
    builder.set_size(2);
    builder.set_scroll("1m");
    builder.set_sort(json!([{"name": "asc"}]));
    let first = api
        .search()
        .search::<Item>(&[index], &builder)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.sources(), vec![&item("a"), &item("b")]);

    let scroll_id = first._scroll_id.unwrap();
    let next = api
        .search()
        .scroll::<Item>(&scroll_id, "1m")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.sources(), vec![&item("c")]);

    assert!(matches!(
        api.search()
            .search::<Item>(&["uiuifree_elastic_test_missing"], &QueryBuilder::new())
            .await,
        Err(ElasticError::Status(404, _))
    ));
}

#[tokio::test]
async fn first_search() {
    let index = "uiuifree_elastic_test_first";
    let api = index_with(index, &["a", "b"]).await;

    let hit = api
        .search()
        .first_search::<Item>(index, match_name("b"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hit._source, Some(item("b")));

    assert!(api
        .search()
        .first_search::<Item>(index, match_name("none"))
        .await
        .unwrap()
        .is_none());
    // インデックスが無いときは hits の無いエラー応答になる
    assert!(api
        .search()
        .first_search::<Item>("uiuifree_elastic_test_missing", QueryBuilder::new())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn update_and_delete_by_query() {
    let index = "uiuifree_elastic_test_by_query";
    let api = index_with(index, &["a", "b"]).await;

    let mut builder = match_name("a");
    builder.set_script(json!({"source": "ctx._source.name = 'z'"}));
    api.update_by_query()
        .index(index, &builder, true)
        .await
        .unwrap();
    assert_eq!(
        api.get().source::<Item>(index, "0").await.unwrap(),
        item("z")
    );

    api.delete_by_query()
        .index(index, &match_name("z"), true)
        .await
        .unwrap();
    let rest = api
        .search()
        .search::<Item>(&[index], &QueryBuilder::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rest.sources(), vec![&item("b")]);

    let missing = "uiuifree_elastic_test_missing";
    assert!(matches!(
        api.update_by_query()
            .index(missing, &QueryBuilder::new(), false)
            .await,
        Err(ElasticError::NotFound(_))
    ));
    assert!(matches!(
        api.delete_by_query()
            .index(missing, &QueryBuilder::new(), false)
            .await,
        Err(ElasticError::NotFound(message)) if message == "not found index"
    ));
}

#[tokio::test]
async fn ilm_policy() {
    let api = api();
    let acknowledged = api
        .ilm()
        .put_lifecycle(
            "uiuifree_elastic_test_policy",
            json!({"policy": {"phases": {"delete": {"min_age": "30d", "actions": {"delete": {}}}}}}),
        )
        .await
        .unwrap();
    assert!(acknowledged);

    assert!(matches!(
        api.ilm()
            .put_lifecycle(
                "uiuifree_elastic_test_policy",
                json!({"policy": {"unknown": 1}})
            )
            .await,
        Err(ElasticError::Response(_))
    ));
}

#[tokio::test]
async fn documents_not_matching_type_fail_to_parse() {
    // keyword に数値を入れると _source には数値のまま残り、Item（name は文字列）として読めない
    let index = "uiuifree_elastic_test_numeric";
    let api = fresh_index(index).await;
    for id in ["1", "2"] {
        api.index()
            .doc(index, id, json!({"name": 1}), true)
            .await
            .unwrap();
    }

    assert!(matches!(
        api.get().source::<Item>(index, "1").await,
        Err(ElasticError::JsonParse(body)) if body == r#"{"name":1}"#
    ));
    assert!(matches!(
        api.search()
            .search::<Item>(&[index], &QueryBuilder::new())
            .await,
        Err(ElasticError::JsonParse(_))
    ));
    assert!(matches!(
        api.search()
            .first_search::<Item>(index, QueryBuilder::new())
            .await,
        Err(ElasticError::Response(_))
    ));

    let mut builder = QueryBuilder::new();
    builder.set_size(1);
    builder.set_scroll("1m");
    assert!(matches!(
        api.search().search::<Item>(&[index], &builder).await,
        Err(ElasticError::JsonParse(_))
    ));
    // スクロールの続きを読むため、型を問わない Value で開始する
    let started = api
        .search()
        .search::<Value>(&[index], &builder)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        api.search()
            .scroll::<Item>(&started._scroll_id.unwrap(), "1m")
            .await,
        Err(ElasticError::Response(_))
    ));
}
