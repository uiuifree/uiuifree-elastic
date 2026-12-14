//! 環境変数 `ELASTIC_HOST` を書き換えるので、他のテストと別のバイナリに分けている。

use uiuifree_elastic::el_client;
use uiuifree_elastic::error::ElasticError;

#[test]
fn el_client_reads_elastic_host() {
    std::env::set_var("ELASTIC_HOST", "not a url");
    assert!(matches!(el_client(), Err(ElasticError::Connection(_))));

    std::env::set_var("ELASTIC_HOST", "http://localhost:9200");
    assert!(el_client().is_ok());

    // 未設定なら http://localhost:9200 に向ける
    std::env::remove_var("ELASTIC_HOST");
    assert!(el_client().is_ok());
}
