//! Elasticsearch が想定外の応答を返したときと、接続できないときの扱い。
//! 実物では起こしにくい応答をモックサーバで返す。

use crate::{item, Item};
use elastic_query_builder::QueryBuilder;
use serde_json::json;
use tokio::net::TcpListener;
use uiuifree_elastic::error::ElasticError;
use uiuifree_elastic::{el_single_node, DeleteApi, ElasticApi};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn mock(http_method: &str, url_path: &str, response: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method(http_method))
        .and(path(url_path))
        .respond_with(response)
        .mount(&server)
        .await;
    server
}

fn api(server: &MockServer) -> ElasticApi {
    ElasticApi::new(el_single_node(&server.uri()))
}

#[tokio::test]
async fn non_json_body_is_json_parse_error() {
    let server = mock(
        "GET",
        "/idx/_source/1",
        ResponseTemplate::new(200).set_body_string("not json"),
    )
    .await;
    assert!(matches!(
        api(&server).get().source::<Item>("idx", "1").await,
        Err(ElasticError::JsonParse(_))
    ));
}

#[tokio::test]
async fn get_doc_reads_document() {
    // elastic_parser::Doc は `_type` を必須にしているので、それを含む応答で読む
    let server = mock(
        "GET",
        "/idx/_doc/1",
        ResponseTemplate::new(200).set_body_json(json!({
            "_index": "idx",
            "_type": "_doc",
            "_id": "1",
            "_source": {"name": "one"}
        })),
    )
    .await;
    let doc = api(&server).get().doc::<Item>("idx", "1").await.unwrap();
    assert_eq!(doc._id, "1");
    assert_eq!(doc._source, Some(item("one")));
}

#[tokio::test]
async fn index_not_found() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({})))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({})))
        .mount(&server)
        .await;
    let api = api(&server);

    assert!(matches!(
        api.index().create("idx", json!({}), false).await,
        Err(ElasticError::NotFound(message)) if message == "not found entity"
    ));
    assert!(matches!(
        api.index().doc("idx", "1", json!({}), false).await,
        Err(ElasticError::NotFound(message)) if message == "not found entity: 1"
    ));
    assert!(matches!(
        api.ilm().put_lifecycle("policy", json!({})).await,
        Err(ElasticError::NotFound(message)) if message == "not found ILM"
    ));
}

#[tokio::test]
async fn by_query_server_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    let api = api(&server);

    assert!(matches!(
        api.update_by_query().index("idx", &QueryBuilder::new(), false).await,
        Err(ElasticError::Response(body)) if body == "boom"
    ));
    assert!(matches!(
        api.delete_by_query().index("idx", &QueryBuilder::new(), false).await,
        Err(ElasticError::Response(body)) if body == "boom"
    ));
}

#[tokio::test]
async fn ilm_without_acknowledged_is_false() {
    let server = mock(
        "PUT",
        "/_ilm/policy/policy",
        ResponseTemplate::new(200).set_body_string("not json"),
    )
    .await;
    assert!(!api(&server)
        .ilm()
        .put_lifecycle("policy", json!({}))
        .await
        .unwrap());
}

/// 待ち受けを閉じたポートに向けたクライアント
async fn unreachable_api() -> ElasticApi {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    ElasticApi::new(el_single_node(&format!("http://{addr}")))
}

#[tokio::test]
async fn connection_failure() {
    let api = unreachable_api().await;
    let item = Item::default();
    let mut scroll = QueryBuilder::new();
    scroll.set_scroll("1m");

    assert!(matches!(
        DeleteApi::new(&api).doc("idx", "1").await,
        Err(ElasticError::Response(_))
    ));

    // 検索系はスクロール付きの検索・スクロール・先頭1件の取得が None を返す
    assert!(api
        .search()
        .search::<Item>(&["idx"], &scroll)
        .await
        .unwrap()
        .is_none());
    assert!(api
        .search()
        .scroll::<Item>("id", "1m")
        .await
        .unwrap()
        .is_none());
    assert!(api
        .search()
        .first_search::<Item>("idx", QueryBuilder::new())
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        api.search()
            .search::<Item>(&["idx"], &QueryBuilder::new())
            .await,
        Err(ElasticError::Send(_))
    ));

    assert!(matches!(
        api.indices().get_alias(&["idx"]).await,
        Err(ElasticError::Connection(_))
    ));
    assert!(matches!(
        api.indices().exist_alias(&["idx"]).await,
        Err(ElasticError::Connection(_))
    ));
    assert!(matches!(
        api.indices().update_alias(json!({})).await,
        Err(ElasticError::Connection(_))
    ));
    assert!(matches!(
        api.indices().exists("idx").await,
        Err(ElasticError::Connection(_))
    ));
    assert!(matches!(
        api.indices().refresh("idx").await,
        Err(ElasticError::Connection(_))
    ));
    assert!(matches!(
        api.indices().create("idx", json!({})).await,
        Err(ElasticError::Send(_))
    ));
    assert!(matches!(
        api.indices().put_index_template("idx", json!({})).await,
        Err(ElasticError::Send(_))
    ));
    assert!(matches!(
        api.indices().exists_index_template::<()>("idx").await,
        Err(ElasticError::Send(_))
    ));
    assert!(matches!(
        api.indices().delete("idx").await,
        Err(ElasticError::Response(_))
    ));
    // 存在確認に失敗したら削除を飛ばし、作成の失敗を返す
    assert!(matches!(
        api.indices().recreate("idx", json!({})).await,
        Err(ElasticError::Send(_))
    ));

    assert!(matches!(
        api.get().source::<Item>("idx", "1").await,
        Err(ElasticError::Send(_))
    ));
    assert!(matches!(
        api.update().doc("idx", "1", json!({}), false).await,
        Err(ElasticError::Response(_))
    ));
    assert!(matches!(
        api.bulk().bulk(vec![&item], false).await,
        Err(ElasticError::Send(_))
    ));
    assert!(matches!(
        api.bulk().insert_index("idx", vec![&item]).await,
        Err(ElasticError::Response(_))
    ));
    assert!(matches!(
        api.bulk()
            .insert_index_by_id("idx", "1", &item, false)
            .await,
        Err(ElasticError::Response(_))
    ));
    assert!(matches!(
        api.index().doc("idx", "1", &item, false).await,
        Err(ElasticError::Response(_))
    ));
    assert!(matches!(
        api.update_by_query()
            .index("idx", &QueryBuilder::new(), false)
            .await,
        Err(ElasticError::Response(_))
    ));
    assert!(matches!(
        api.ilm().put_lifecycle("policy", json!({})).await,
        Err(ElasticError::Response(_))
    ));
}

#[test]
fn error_display_shows_message() {
    let cases = [
        (ElasticError::Connection("a".to_string()), "a"),
        (ElasticError::Send("b".to_string()), "b"),
        (ElasticError::JsonParse("c".to_string()), "c"),
        (ElasticError::Status(500, "d".to_string()), "d"),
        (ElasticError::Response("e".to_string()), "e"),
        (ElasticError::NotFound("f".to_string()), "f"),
    ];
    for (error, message) in cases {
        assert_eq!(error.to_string(), message);
    }
}

#[tokio::test]
async fn recreate_returns_delete_failure() {
    // 存在確認の 1 回だけ 200 を返して待ち受けを閉じ、続く削除を接続できなくする
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut buf).await;
        tokio::io::AsyncWriteExt::write_all(
            &mut socket,
            b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        )
        .await
        .unwrap();
    });
    let api = ElasticApi::new(el_single_node(&format!("http://{addr}")));
    let res = api.indices().recreate("idx", json!({})).await;
    server.await.unwrap();
    assert!(matches!(res, Err(ElasticError::Response(_))));
}
