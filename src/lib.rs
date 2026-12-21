//! Elasticsearch の検索・取得・登録・インデックス操作を短く書けるようにした、
//! [`elasticsearch`] クレートの薄いラッパーです。
//!
//! [`ElasticApi`] から操作の種類ごとの API（[`ElasticApi::search`]・[`ElasticApi::index`] など）を取り出して使います。
//! 検索の条件は [`elastic_query_builder`] で組み、検索の応答は [`elastic_parser`] の型で受け取ります。
//!
//! ```no_run
//! use serde::{Deserialize, Serialize};
//! use uiuifree_elastic::elastic_query_builder::query::match_query::MatchQuery;
//! use uiuifree_elastic::elastic_query_builder::QueryBuilder;
//! use uiuifree_elastic::{el_client, ElasticApi};
//!
//! #[derive(Clone, Serialize, Deserialize)]
//! struct Item {
//!     name: String,
//! }
//!
//! # async fn run() -> Result<(), uiuifree_elastic::error::ElasticError> {
//! // 接続先は環境変数 ELASTIC_HOST（.env も読む）。無ければ http://localhost:9200
//! let api = ElasticApi::new(el_client()?);
//!
//! api.index()
//!     .doc("items", "1", Item { name: "apple".to_string() }, true)
//!     .await?;
//!
//! let mut query = QueryBuilder::new();
//! query.set_query(MatchQuery::new("name", "apple"));
//! if let Some(res) = api.search().search::<Item>(&["items"], &query).await? {
//!     println!("{} 件", res.total_value());
//! }
//! # Ok(())
//! # }
//! ```

pub mod error;

use crate::error::ElasticError;
use dotenv::dotenv;
use elastic_parser::{Doc, Hit, SearchResponse, Shards};
use elastic_query_builder::QueryBuilder;
use elasticsearch::http::request::JsonBody;
use elasticsearch::http::response::Response;
pub use elasticsearch::http::transport::*;
use elasticsearch::indices::{
    IndicesCreateParts, IndicesDeleteParts, IndicesExistsAliasParts,
    IndicesExistsIndexTemplateParts, IndicesExistsParts, IndicesGetAliasParts,
    IndicesPutIndexTemplateParts, IndicesRefreshParts,
};
pub use elasticsearch::Elasticsearch;
use elasticsearch::{
    BulkParts, DeleteByQueryParts, DeleteParts, Error, GetParts, GetSourceParts, IndexParts,
    ScrollParts, SearchParts, UpdateByQueryParts, UpdateParts,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::env;

pub use elastic_parser;
pub use elastic_query_builder;
pub use elasticsearch::http::Url;
use elasticsearch::ilm::IlmPutLifecycleParts;
use elasticsearch::params::Refresh;

/// 環境変数 `ELASTIC_HOST` の接続先につなぐクライアントを作る。
///
/// カレントディレクトリの `.env` も読む。`ELASTIC_HOST` が無ければ `http://localhost:9200` につなぐ。
/// URL として読めないときは [`ElasticError::Connection`] を返す。
pub fn el_client() -> Result<Elasticsearch, ElasticError> {
    dotenv().ok();
    let host = env::var("ELASTIC_HOST").unwrap_or("http://localhost:9200".to_string());
    match Transport::single_node(host.as_str()) {
        Ok(v) => Ok(Elasticsearch::new(v)),
        Err(e) => Err(ElasticError::Connection(e.to_string())),
    }
}

/// 指定した URL の 1 台につなぐクライアントを作る。
///
/// # Panics
///
/// `url` が URL として読めないとき。
pub fn el_single_node(url: &str) -> Elasticsearch {
    let pool = SingleNodeConnectionPool::new(Url::parse(url).unwrap());
    Elasticsearch::new(TransportBuilder::new(pool).build().unwrap())
}

fn bool_to_refresh(value: bool) -> Refresh {
    if value {
        Refresh::True
    } else {
        Refresh::False
    }
}

async fn parse_response<T: for<'de> serde::Deserialize<'de>>(
    input: Result<Response, Error>,
) -> Result<T, ElasticError> {
    let input = match input {
        Ok(v) => v,
        Err(e) => return Err(ElasticError::Send(e.to_string())),
    };
    let status_code = input.status_code().as_u16();
    if status_code != 200 {
        let c = input.text().await;
        return Err(ElasticError::Status(status_code, c.unwrap()));
    }
    let v = match input.json::<Value>().await {
        Ok(v) => v,
        Err(e) => return Err(ElasticError::JsonParse(e.to_string())),
    };
    match serde_json::from_value(v.clone()) {
        Ok(v) => Ok(v),
        Err(_) => Err(ElasticError::JsonParse(v.to_string())),
    }
}

/// 操作の入口。[`Elasticsearch`] のクライアントを包み、操作の種類ごとの API を返す。
pub struct ElasticApi {
    client: Elasticsearch,
}

impl ElasticApi {
    /// クライアントを包んで作る。
    pub fn new(client: Elasticsearch) -> ElasticApi {
        ElasticApi { client }
    }
    /// ドキュメントを ID で取得する APIを返す。
    pub fn get(&self) -> GetApi<'_> {
        GetApi::new(self)
    }
    /// ドキュメントを部分更新する APIを返す。
    pub fn update(&self) -> UpdateApi<'_> {
        UpdateApi::new(self)
    }
    /// インデックス・エイリアス・インデックステンプレートを操作する APIを返す。
    pub fn indices(&self) -> IndicesApi<'_> {
        IndicesApi::new(self)
    }
    /// 検索とスクロールの APIを返す。
    pub fn search(&self) -> SearchApi<'_> {
        SearchApi::new(self)
    }
    /// 一括処理（`_bulk`）の APIを返す。
    pub fn bulk(&self) -> BulkApi<'_> {
        BulkApi::new(self)
    }
    /// ドキュメントを登録する APIを返す。
    pub fn index(&self) -> IndexApi<'_> {
        IndexApi::new(self)
    }
    /// 条件に合うドキュメントを削除する APIを返す。
    pub fn delete_by_query(&self) -> DeleteByQueryApi<'_> {
        DeleteByQueryApi::new(self)
    }
    /// 条件に合うドキュメントを更新する APIを返す。
    pub fn update_by_query(&self) -> UpdateByQuery<'_> {
        UpdateByQuery::new(self)
    }
    /// インデックスのライフサイクル管理（ILM）の APIを返す。
    pub fn ilm(&self) -> IlmApi<'_> {
        IlmApi::new(self)
    }
}

/// 検索とスクロールの API。[`ElasticApi::search`] で取り出す。
pub struct SearchApi<'a> {
    api: &'a ElasticApi,
}

impl SearchApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> SearchApi<'_> {
        SearchApi { api }
    }
}

/// ドキュメントを ID で取得する API。[`ElasticApi::get`] で取り出す。
pub struct GetApi<'a> {
    api: &'a ElasticApi,
}

impl GetApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> GetApi<'_> {
        GetApi { api }
    }
}

/// ドキュメントを ID で削除する API。[`DeleteApi::new`] で作る。
pub struct DeleteApi<'a> {
    api: &'a ElasticApi,
}

impl DeleteApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> DeleteApi<'_> {
        DeleteApi { api }
    }
}

/// 中身の無い型。どの API も返さない。
pub struct DeleteDocResponse {}

impl DeleteApi<'_> {
    /// `index` の `id` のドキュメントを削除し、応答をそのまま返す。
    ///
    /// 404 などのステータスはエラーにしないので、[`Response::status_code`] で確かめる。
    /// 送れなかったときは [`ElasticError::Response`] を返す。
    pub async fn doc(&self, index: &str, id: &str) -> Result<Response, ElasticError> {
        self.api
            .client
            .delete(DeleteParts::IndexId(index, id))
            .send()
            .await
            .map_err(|e| ElasticError::Response(e.to_string()))
    }
}

impl SearchApi<'_> {
    /// `index` を `query_builder` の条件で検索する。
    ///
    /// `query_builder` にスクロールの保持時間（`set_scroll`）があれば、スクロールを始める検索にする。
    /// 続きは応答の `_scroll_id` を [`SearchApi::scroll`] に渡して取る。
    ///
    /// - 200 以外のステータス（インデックスが無いなど）は [`ElasticError::Status`]
    /// - 応答を `T` として読めないときは [`ElasticError::JsonParse`]
    /// - 送れなかったときは [`ElasticError::Send`]。ただしスクロールのときは `Ok(None)` を返す
    pub async fn search<T>(
        &self,
        index: &[&str],
        query_builder: &QueryBuilder,
    ) -> Result<Option<SearchResponse<T>>, ElasticError>
    where
        T: DeserializeOwned + 'static + Clone,
    {
        if !query_builder.get_scroll().is_empty() {
            let response = match self
                .api
                .client
                .search(SearchParts::Index(index))
                .body(query_builder.build())
                .from(query_builder.get_from())
                .size(query_builder.get_size())
                .scroll(query_builder.get_scroll())
                .send()
                .await
            {
                Ok(v) => v,
                Err(_) => return Ok(None),
            };
            return match response.json::<SearchResponse<T>>().await {
                Ok(v) => Ok(Some(v)),
                Err(e) => Err(ElasticError::JsonParse(e.to_string())),
            };
        }

        let res = self
            .api
            .client
            .search(SearchParts::Index(index))
            .body(query_builder.build())
            .from(query_builder.get_from())
            .size(query_builder.get_size())
            .send()
            .await;
        parse_response(res).await
    }
    /// [`SearchApi::search`] で始めたスクロールの続きを取る。`alive` は次の保持時間（`"1m"` など）。
    ///
    /// 送れなかったときは `Ok(None)`、応答を `T` として読めないときは [`ElasticError::Response`] を返す。
    pub async fn scroll<T>(
        &self,
        scroll_id: &str,
        alive: &str,
    ) -> Result<Option<SearchResponse<T>>, ElasticError>
    where
        T: DeserializeOwned + 'static + Clone,
    {
        let response = match self
            .api
            .client
            .scroll(ScrollParts::ScrollId(scroll_id))
            .scroll(alive)
            .send()
            .await
        {
            Ok(v) => v,
            Err(_) => return Ok(None),
        };
        match response.json::<SearchResponse<T>>().await {
            Ok(v) => Ok(Some(v)),
            Err(e) => Err(ElasticError::Response(e.to_string())),
        }
    }

    /// `index` を `query_builder` の条件で検索し、先頭の 1 件だけを返す。
    ///
    /// 当たりが無いとき・インデックスが無いとき・送れなかったときは `Ok(None)` を返す。
    /// 応答を `T` として読めないときは [`ElasticError::Response`] を返す。
    pub async fn first_search<T>(
        &self,
        index: &str,
        query_builder: QueryBuilder,
    ) -> Result<Option<Hit<T>>, ElasticError>
    where
        T: DeserializeOwned + 'static + Clone,
    {
        let response = match self
            .api
            .client
            .search(SearchParts::Index(&[index]))
            .body(query_builder.build())
            .size(1)
            .send()
            .await
        {
            Ok(v) => v,
            Err(_) => return Ok(None),
        };
        match response.json::<SearchResponse<T>>().await {
            Ok(v) => Ok(v.hits.and_then(|hits| hits.hits).and_then(|mut v| v.pop())),
            Err(e) => Err(ElasticError::Response(e.to_string())),
        }
    }
}

/// インデックス・エイリアス・インデックステンプレートを操作する API。[`ElasticApi::indices`] で取り出す。
pub struct IndicesApi<'a> {
    api: &'a ElasticApi,
}

impl IndicesApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> IndicesApi<'_> {
        IndicesApi { api }
    }
}

impl IndicesApi<'_> {
    /// `index` に付いているエイリアスを、Elasticsearch の応答の JSON のまま返す。
    ///
    /// 200 以外（インデックスが無いなど）は [`ElasticError::NotFound`]、送れなかったときは [`ElasticError::Connection`]。
    pub async fn get_alias(&self, index: &[&str]) -> Result<Value, ElasticError> {
        let res = self
            .api
            .client
            .indices()
            .get_alias(IndicesGetAliasParts::Index(index))
            .send()
            .await;

        match res {
            Ok(v) => {
                if v.status_code() != 200 {
                    return Err(ElasticError::NotFound(index.join(",")));
                }
                Ok(v.json().await.unwrap())
            }
            Err(err) => Err(ElasticError::Connection(err.to_string())),
        }
    }
    /// エイリアス `index` があれば `Ok(())` を返す。
    ///
    /// 無いときは [`ElasticError::NotFound`]、送れなかったときは [`ElasticError::Connection`]。
    pub async fn exist_alias(&self, index: &[&str]) -> Result<(), ElasticError> {
        let res = self
            .api
            .client
            .indices()
            .exists_alias(IndicesExistsAliasParts::Name(index))
            .send()
            .await;

        match res {
            Ok(v) => {
                if v.status_code() != 200 {
                    return Err(ElasticError::NotFound(index.join(",")));
                }
                Ok(())
            }
            Err(err) => Err(ElasticError::Connection(err.to_string())),
        }
    }
    /// エイリアスを付け替える（`_aliases`）。`value` は `{"actions": [...]}` の形の本文。
    ///
    /// 200 以外は本文つきの [`ElasticError::Status`]、送れなかったときは [`ElasticError::Connection`]。
    pub async fn update_alias(&self, value: Value) -> Result<Value, ElasticError> {
        let res = self
            .api
            .client
            .indices()
            .update_aliases()
            .body(value)
            .send()
            .await;

        match res {
            Ok(v) => {
                if v.status_code() != 200 {
                    return Err(ElasticError::Status(
                        v.status_code().as_u16(),
                        v.text().await.unwrap_or_default(),
                    ));
                }
                Ok(v.json().await.unwrap())
            }
            Err(err) => Err(ElasticError::Connection(err.to_string())),
        }
    }
    /// インデックス `index` があれば `Ok(())` を返す。
    ///
    /// 無いときは [`ElasticError::NotFound`]、送れなかったときは [`ElasticError::Connection`]。
    pub async fn exists(&self, index: &str) -> Result<(), ElasticError> {
        let res = self
            .api
            .client
            .indices()
            .exists(IndicesExistsParts::Index(&[index]))
            .send()
            .await;
        match res {
            Ok(v) if v.status_code() == 200 => Ok(()),
            Ok(_) => Err(ElasticError::NotFound(index.to_string())),
            Err(e) => Err(ElasticError::Connection(e.to_string())),
        }
    }
    /// インデックス `index` をリフレッシュし、検索に反映させる。
    ///
    /// 200 以外（インデックスが無いなど）は [`ElasticError::Status`]、送れなかったときは [`ElasticError::Connection`]。
    pub async fn refresh(&self, index: &str) -> Result<IndicesRefreshResponse, ElasticError> {
        let res = self
            .api
            .client
            .indices()
            .refresh(IndicesRefreshParts::Index(&[index]))
            .send()
            .await;
        if let Err(e) = &res {
            return Err(ElasticError::Connection(e.to_string()));
        }

        parse_response(res).await
    }
    /// インデックス `index` を `json`（settings・mappings など）で作る。
    ///
    /// 作れたら `true`、既にあるなど 200 以外なら `false` を返す。送れなかったときは [`ElasticError::Send`]。
    pub async fn create<T>(&self, index: &str, json: T) -> Result<bool, ElasticError>
    where
        T: Serialize,
    {
        match self
            .api
            .client
            .indices()
            .create(IndicesCreateParts::Index(index))
            .body(json)
            .send()
            .await
        {
            Ok(v) => Ok(v.status_code() == 200),
            Err(e) => Err(ElasticError::Send(e.to_string())),
        }
    }
    /// インデックステンプレート `index` を `json` の内容で作るか置き換える。
    ///
    /// 200 なら `true`、それ以外は `false` を返す。送れなかったときは [`ElasticError::Send`]。
    pub async fn put_index_template<T>(&self, index: &str, json: T) -> Result<bool, ElasticError>
    where
        T: Serialize,
    {
        match self
            .api
            .client
            .indices()
            .put_index_template(IndicesPutIndexTemplateParts::Name(index))
            .body(json)
            .send()
            .await
        {
            Ok(v) => Ok(v.status_code() == 200),
            Err(e) => Err(ElasticError::Send(e.to_string())),
        }
    }
    /// インデックステンプレート `index` があれば `true`、無ければ `false` を返す。型引数 `T` は使わない（`::<()>` でよい）。
    ///
    /// 送れなかったときは [`ElasticError::Send`]。
    pub async fn exists_index_template<T>(&self, index: &str) -> Result<bool, ElasticError> {
        match self
            .api
            .client
            .indices()
            .exists_index_template(IndicesExistsIndexTemplateParts::Name(index))
            .send()
            .await
        {
            Ok(v) => Ok(v.status_code() == 200),
            Err(e) => Err(ElasticError::Send(e.to_string())),
        }
    }

    /// インデックス `index` を削除する。
    ///
    /// 消せたら `true`、無いなど 200 以外なら `false` を返す。送れなかったときは [`ElasticError::Response`]。
    pub async fn delete(&self, index: &str) -> Result<bool, ElasticError> {
        match self
            .api
            .client
            .indices()
            .delete(IndicesDeleteParts::Index(&[index]))
            .send()
            .await
        {
            Ok(v) => Ok(v.status_code() == 200),
            Err(e) => Err(ElasticError::Response(e.to_string())),
        }
    }

    /// インデックス `index` があれば削除してから、`json` で作り直す。戻り値は [`IndicesApi::create`] と同じ。
    pub async fn recreate<T>(&self, index: &str, json: T) -> Result<bool, ElasticError>
    where
        T: Serialize,
    {
        if self.api.indices().exists(index).await.is_ok() {
            self.api.indices().delete(index).await?;
        }
        self.api.indices().create(index, json).await
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
/// [`IndicesApi::refresh`] の応答。
pub struct IndicesRefreshResponse {
    /// リフレッシュしたシャードの数（成功・失敗）。
    pub _shards: Option<Shards>,
}

impl GetApi<'_> {
    /// `index` の `id` のドキュメントの `_source` を `T` として返す。
    ///
    /// 200 以外（ドキュメントが無いなど）は [`ElasticError::Status`]、`T` として読めないときは [`ElasticError::JsonParse`]、
    /// 送れなかったときは [`ElasticError::Send`]。
    pub async fn source<T: for<'de> serde::Deserialize<'de>>(
        &self,
        index: &str,
        id: &str,
    ) -> Result<T, ElasticError> {
        let res = self
            .api
            .client
            .get_source(GetSourceParts::IndexId(index, id))
            .send()
            .await;
        parse_response(res).await
    }
    /// `index` の `id` のドキュメントを、`_index`・`_id` などと一緒に [`Doc`] で返す。
    ///
    /// [`Doc`] は `_type` を必須にしている。Elasticsearch 8 以降の応答には `_type` が無いため
    /// [`ElasticError::JsonParse`] になる。8 以降では [`GetApi::source`] を使う。
    pub async fn doc<T: for<'de> serde::Deserialize<'de>>(
        &self,
        index: &str,
        id: &str,
    ) -> Result<Doc<T>, ElasticError> {
        let res = self
            .api
            .client
            .get(GetParts::IndexId(index, id))
            .send()
            .await;

        parse_response::<Doc<T>>(res).await
    }
}

/// ドキュメントを部分更新する API。[`ElasticApi::update`] で取り出す。
pub struct UpdateApi<'a> {
    api: &'a ElasticApi,
}

impl UpdateApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> UpdateApi<'_> {
        UpdateApi { api }
    }
}

impl UpdateApi<'_> {
    /// `index` の `id` のドキュメントに `source` のフィールドを上書きする（`{"doc": source}` の部分更新）。
    /// `refresh` が `true` なら、返る前に検索へ反映させる。
    ///
    /// ドキュメントが無いときは [`ElasticError::NotFound`]、ほかの 200 以外と送れなかったときは [`ElasticError::Response`]。
    pub async fn doc<T: serde::Serialize>(
        &self,
        index: &str,
        id: &str,
        source: T,
        refresh: bool,
    ) -> Result<(), ElasticError> {
        let res = match self
            .api
            .client
            .update(UpdateParts::IndexId(index, id))
            .refresh(bool_to_refresh(refresh))
            .body(json!({ "doc": source }))
            .send()
            .await
        {
            Ok(v) => v,
            Err(e) => return Err(ElasticError::Response(e.to_string())),
        };
        if res.status_code() == 404 {
            return Err(ElasticError::NotFound(format!("not found entity: {}", id)));
        }
        if res.status_code() != 200 {
            return Err(ElasticError::Response(res.text().await.unwrap_or_default()));
        }
        Ok(())
    }
}

/// 一括処理（`_bulk`）の API。[`ElasticApi::bulk`] で取り出す。
pub struct BulkApi<'a> {
    api: &'a ElasticApi,
}

impl BulkApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> BulkApi<'_> {
        BulkApi { api }
    }
}

impl BulkApi<'_> {
    /// `sources` を 1 行ずつ並べて `_bulk` に送り、応答の JSON を返す。
    ///
    /// `sources` には操作の行（`{"create": {"_index": ..., "_id": ...}}` など）と本文の行を交互に入れる。
    /// 一部の操作が失敗しても `Ok` になるので、応答の `errors` を確かめる。
    /// 200 以外（空の `sources` など）は [`ElasticError::Status`]、送れなかったときは [`ElasticError::Send`]。
    pub async fn bulk<T: serde::Serialize>(
        &self,
        sources: Vec<T>,
        refresh: bool,
    ) -> Result<Value, ElasticError> {
        let body: Vec<JsonBody<_>> = sources
            .into_iter()
            .map(|source| json!(source).into())
            .collect();

        parse_response(
            self.api
                .client
                .bulk(BulkParts::None)
                .body(body)
                .refresh(bool_to_refresh(refresh))
                .send()
                .await,
        )
        .await
    }
    /// `sources` を `index` に ID を自動で付けて一括登録し、応答をそのまま返す。
    ///
    /// ステータスはエラーにしないので、[`Response::status_code`] で確かめる。送れなかったときは [`ElasticError::Response`]。
    pub async fn insert_index<T: serde::Serialize>(
        &self,
        index: &str,
        sources: Vec<T>,
    ) -> Result<Response, ElasticError> {
        let mut body: Vec<JsonBody<_>> = Vec::with_capacity(sources.len() * 2);
        for source in sources {
            body.push(json!({"index": {}}).into());
            body.push(json!(source).into())
        }
        self.api
            .client
            .bulk(BulkParts::Index(index))
            .body(body)
            .send()
            .await
            .map_err(|e| ElasticError::Response(e.to_string()))
    }
    /// `source` を `index` に `id` を付けて `_bulk` で登録し、応答をそのまま返す。
    ///
    /// ステータスはエラーにしないので、[`Response::status_code`] で確かめる。送れなかったときは [`ElasticError::Response`]。
    pub async fn insert_index_by_id<T: serde::Serialize>(
        &self,
        index: &str,
        id: &str,
        source: T,
        refresh: bool,
    ) -> Result<Response, ElasticError> {
        let body: Vec<JsonBody<_>> =
            vec![json!({"index": {"_id":id}}).into(), json!(source).into()];
        self.api
            .client
            .bulk(BulkParts::Index(index))
            .body(body)
            .refresh(bool_to_refresh(refresh))
            .send()
            .await
            .map_err(|e| ElasticError::Response(e.to_string()))
    }
}

/// ドキュメントを登録する API。[`ElasticApi::index`] で取り出す。
///
/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-index_.html>
pub struct IndexApi<'a> {
    api: &'a ElasticApi,
}

impl IndexApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> IndexApi<'_> {
        IndexApi { api }
    }
}

/// 書き込み系 API の応答を確かめる。404 は `NotFound`、200/201 以外は本文つきの `Response` にする
async fn check_written(
    res: Result<Response, Error>,
    not_found: impl FnOnce() -> String,
) -> Result<Response, ElasticError> {
    let res = match res {
        Ok(v) => v,
        Err(e) => return Err(ElasticError::Response(e.to_string())),
    };
    if res.status_code() == 404 {
        return Err(ElasticError::NotFound(not_found()));
    }
    if res.status_code() != 200 && res.status_code() != 201 {
        return Err(ElasticError::Response(res.text().await.unwrap_or_default()));
    }
    Ok(res)
}

impl IndexApi<'_> {
    /// `source` を `index` に ID を自動で付けて登録する。`refresh` が `true` なら、返る前に検索へ反映させる。
    ///
    /// 404 は [`ElasticError::NotFound`]、ほかの 200・201 以外（マッピングと合わないなど）と送れなかったときは [`ElasticError::Response`]。
    pub async fn create<T: serde::Serialize>(
        &self,
        index: &str,
        source: T,
        refresh: bool,
    ) -> Result<(), ElasticError> {
        let res = self
            .api
            .client
            .index(IndexParts::Index(index))
            .refresh(bool_to_refresh(refresh))
            .body(source)
            .send()
            .await;
        check_written(res, || "not found entity".to_string()).await?;
        Ok(())
    }
    /// `source` を `index` に `id` で登録する。同じ ID があれば置き換える。
    /// `refresh` が `true` なら、返る前に検索へ反映させる。
    ///
    /// 404 は [`ElasticError::NotFound`]、ほかの 200・201 以外（マッピングと合わないなど）と送れなかったときは [`ElasticError::Response`]。
    pub async fn doc<T: serde::Serialize>(
        &self,
        index: &str,
        id: &str,
        source: T,
        refresh: bool,
    ) -> Result<(), ElasticError> {
        let res = self
            .api
            .client
            .index(IndexParts::IndexId(index, id))
            .refresh(bool_to_refresh(refresh))
            .body(source)
            .send()
            .await;
        check_written(res, || format!("not found entity: {}", id)).await?;
        Ok(())
    }
}

/// 条件に合うドキュメントを更新する API。[`ElasticApi::update_by_query`] で取り出す。
///
/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-update-by-query.html>
pub struct UpdateByQuery<'a> {
    api: &'a ElasticApi,
}

impl UpdateByQuery<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> UpdateByQuery<'_> {
        UpdateByQuery { api }
    }
}

impl UpdateByQuery<'_> {
    /// `index` の `query_builder` の条件に合うドキュメントを、`query_builder` のスクリプト（`set_script`）で更新する。
    /// `refresh` が `true` なら、返る前に検索へ反映させる。
    ///
    /// インデックスが無いときは [`ElasticError::NotFound`]、ほかの 200 以外と送れなかったときは [`ElasticError::Response`]。
    pub async fn index(
        &self,
        index: &str,
        query_builder: &QueryBuilder,
        refresh: bool,
    ) -> Result<(), ElasticError> {
        let res = match self
            .api
            .client
            .update_by_query(UpdateByQueryParts::Index(&[index]))
            .refresh(refresh)
            .body(query_builder.build())
            .send()
            .await
        {
            Ok(v) => v,
            Err(e) => return Err(ElasticError::Response(e.to_string())),
        };
        if res.status_code() == 404 {
            return Err(ElasticError::NotFound("not found entity".to_string()));
        }
        if res.status_code() != 200 {
            return Err(ElasticError::Response(res.text().await.unwrap_or_default()));
        }
        Ok(())
    }
}

/// 条件に合うドキュメントを削除する API。[`ElasticApi::delete_by_query`] で取り出す。
///
/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-delete-by-query.html>
pub struct DeleteByQueryApi<'a> {
    api: &'a ElasticApi,
}

impl DeleteByQueryApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> DeleteByQueryApi<'_> {
        DeleteByQueryApi { api }
    }
}

impl DeleteByQueryApi<'_> {
    /// `index` の `query_builder` の条件に合うドキュメントを削除する。`refresh` が `true` なら、返る前に検索へ反映させる。
    ///
    /// インデックスが無いときは [`ElasticError::NotFound`]、ほかの 200・201 以外と送れなかったときは [`ElasticError::Response`]。
    pub async fn index(
        &self,
        index: &str,
        query_builder: &QueryBuilder,
        refresh: bool,
    ) -> Result<(), ElasticError> {
        let res = self
            .api
            .client
            .delete_by_query(DeleteByQueryParts::Index(&[index]))
            .body(query_builder.build())
            .refresh(refresh)
            .send()
            .await;
        check_written(res, || "not found index".to_string()).await?;
        Ok(())
    }
}

/// インデックスのライフサイクル管理（ILM）の API。[`ElasticApi::ilm`] で取り出す。
///
/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/index-lifecycle-management-api.html>
pub struct IlmApi<'a> {
    api: &'a ElasticApi,
}

impl IlmApi<'_> {
    /// `api` のクライアントを使って作る。
    pub fn new(api: &ElasticApi) -> IlmApi<'_> {
        IlmApi { api }
    }
}

#[derive(Serialize, Deserialize)]
struct Acknowledged {
    acknowledged: bool,
}
impl IlmApi<'_> {
    /// ILM のポリシー `ilm_name` を `value`（`{"policy": {...}}`）で作るか置き換え、`acknowledged` を返す。
    ///
    /// 404 は [`ElasticError::NotFound`]、ほかの 200・201 以外（ポリシーの形が違うなど）と送れなかったときは [`ElasticError::Response`]。
    /// 応答の `acknowledged` を読めないときは `false` を返す。
    pub async fn put_lifecycle<T: Serialize>(
        &self,
        ilm_name: &str,
        value: T,
    ) -> Result<bool, ElasticError> {
        let res = self
            .api
            .client
            .ilm()
            .put_lifecycle(IlmPutLifecycleParts::Policy(ilm_name))
            .body(value)
            .send()
            .await;
        let res = check_written(res, || "not found ILM".to_string()).await?;
        match res.json::<Acknowledged>().await {
            Ok(v) => Ok(v.acknowledged),
            Err(_) => Ok(false),
        }
    }
}
