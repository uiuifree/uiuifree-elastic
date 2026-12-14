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

pub fn el_client() -> Result<Elasticsearch, ElasticError> {
    dotenv().ok();
    let host = env::var("ELASTIC_HOST").unwrap_or("http://localhost:9200".to_string());
    match Transport::single_node(host.as_str()) {
        Ok(v) => Ok(Elasticsearch::new(v)),
        Err(e) => Err(ElasticError::Connection(e.to_string())),
    }
}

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

pub struct ElasticApi {
    client: Elasticsearch,
}

impl ElasticApi {
    pub fn new(client: Elasticsearch) -> ElasticApi {
        ElasticApi { client }
    }
    pub fn get(&self) -> GetApi<'_> {
        GetApi::new(self)
    }
    pub fn update(&self) -> UpdateApi<'_> {
        UpdateApi::new(self)
    }
    pub fn indices(&self) -> IndicesApi<'_> {
        IndicesApi::new(self)
    }
    pub fn search(&self) -> SearchApi<'_> {
        SearchApi::new(self)
    }
    pub fn bulk(&self) -> BulkApi<'_> {
        BulkApi::new(self)
    }
    pub fn index(&self) -> IndexApi<'_> {
        IndexApi::new(self)
    }
    pub fn delete_by_query(&self) -> DeleteByQueryApi<'_> {
        DeleteByQueryApi::new(self)
    }
    pub fn update_by_query(&self) -> UpdateByQuery<'_> {
        UpdateByQuery::new(self)
    }
    pub fn ilm(&self) -> IlmApi<'_> {
        IlmApi::new(self)
    }
}

pub struct SearchApi<'a> {
    api: &'a ElasticApi,
}

impl SearchApi<'_> {
    pub fn new(api: &ElasticApi) -> SearchApi<'_> {
        SearchApi { api }
    }
}

pub struct GetApi<'a> {
    api: &'a ElasticApi,
}

impl GetApi<'_> {
    pub fn new(api: &ElasticApi) -> GetApi<'_> {
        GetApi { api }
    }
}

pub struct DeleteApi<'a> {
    api: &'a ElasticApi,
}

impl DeleteApi<'_> {
    pub fn new(api: &ElasticApi) -> DeleteApi<'_> {
        DeleteApi { api }
    }
}

pub struct DeleteDocResponse {}

impl DeleteApi<'_> {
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

pub struct IndicesApi<'a> {
    api: &'a ElasticApi,
}

impl IndicesApi<'_> {
    pub fn new(api: &ElasticApi) -> IndicesApi<'_> {
        IndicesApi { api }
    }
}

impl IndicesApi<'_> {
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
pub struct IndicesRefreshResponse {
    pub _shards: Option<Shards>,
}

impl GetApi<'_> {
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

pub struct UpdateApi<'a> {
    api: &'a ElasticApi,
}

impl UpdateApi<'_> {
    pub fn new(api: &ElasticApi) -> UpdateApi<'_> {
        UpdateApi { api }
    }
}

impl UpdateApi<'_> {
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

pub struct BulkApi<'a> {
    api: &'a ElasticApi,
}

impl BulkApi<'_> {
    pub fn new(api: &ElasticApi) -> BulkApi<'_> {
        BulkApi { api }
    }
}

impl BulkApi<'_> {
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

/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-index_.html>
pub struct IndexApi<'a> {
    api: &'a ElasticApi,
}

impl IndexApi<'_> {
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

/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-update-by-query.html>
pub struct UpdateByQuery<'a> {
    api: &'a ElasticApi,
}

impl UpdateByQuery<'_> {
    pub fn new(api: &ElasticApi) -> UpdateByQuery<'_> {
        UpdateByQuery { api }
    }
}

impl UpdateByQuery<'_> {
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

/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-delete-by-query.html>
pub struct DeleteByQueryApi<'a> {
    api: &'a ElasticApi,
}

impl DeleteByQueryApi<'_> {
    pub fn new(api: &ElasticApi) -> DeleteByQueryApi<'_> {
        DeleteByQueryApi { api }
    }
}

impl DeleteByQueryApi<'_> {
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

/// <https://www.elastic.co/guide/en/elasticsearch/reference/current/index-lifecycle-management-api.html>
pub struct IlmApi<'a> {
    api: &'a ElasticApi,
}

impl IlmApi<'_> {
    pub fn new(api: &ElasticApi) -> IlmApi<'_> {
        IlmApi { api }
    }
}

#[derive(Serialize, Deserialize)]
struct Acknowledged {
    acknowledged: bool,
}
impl IlmApi<'_> {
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
