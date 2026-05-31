use crate::{
    error::{AppError, AppResult},
    store::{CommandResult, SetMode, Store},
};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashMap, time::Duration};

#[derive(Debug, Serialize)]
struct Health {
    status: &'static str,
}

#[derive(Debug, Deserialize)]
struct SetRequest {
    value: Value,
    ttl_seconds: Option<u64>,
    nx: Option<bool>,
    xx: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct ExpireRequest {
    ttl_seconds: u64,
}

#[derive(Debug, Deserialize)]
struct IncrRequest {
    by: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct CommandRequest {
    command: String,
    #[serde(default)]
    args: Vec<String>,
    ttl_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct RangeQuery {
    start: Option<isize>,
    stop: Option<isize>,
}

pub fn router(store: Store) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/kv/{key}", get(get_key).put(set_key).delete(delete_key))
        .route("/v1/kv/{key}/exists", get(exists_key))
        .route("/v1/kv/{key}/expire", post(expire_key))
        .route("/v1/kv/{key}/ttl", get(ttl_key))
        .route("/v1/kv/{key}/incr", post(incr_key))
        .route("/v1/lists/{key}", get(list_range).put(list_push_right))
        .route(
            "/v1/lists/{key}/left",
            post(list_push_left).delete(list_pop_left),
        )
        .route(
            "/v1/lists/{key}/right",
            post(list_push_right).delete(list_pop_right),
        )
        .route("/v1/hashes/{key}", get(hash_get_all).put(hash_set))
        .route(
            "/v1/hashes/{key}/{field}",
            get(hash_get).delete(hash_delete),
        )
        .route("/v1/sets/{key}", get(set_members).put(set_add))
        .route(
            "/v1/sets/{key}/{member}",
            get(set_contains).delete(set_remove),
        )
        .route("/v1/commands", post(command))
        .route("/v1/dbsize", get(dbsize))
        .route("/v1/flushdb", post(flushdb))
        .with_state(store)
}

async fn health() -> Json<Health> {
    Json(Health { status: "ok" })
}

async fn get_key(State(store): State<Store>, Path(key): Path<String>) -> AppResult<Json<Value>> {
    match store.get(&key).await? {
        Some(value) => Ok(Json(json!(value))),
        None => Err(AppError::NotFound(key)),
    }
}

async fn set_key(
    State(store): State<Store>,
    Path(key): Path<String>,
    Json(request): Json<SetRequest>,
) -> AppResult<(StatusCode, Json<Value>)> {
    let mode = set_mode(request.nx, request.xx)?;
    let ttl = duration(request.ttl_seconds);
    let changed = store.set(key, request.value, ttl, mode).await?;

    let status = if changed {
        StatusCode::OK
    } else {
        StatusCode::PRECONDITION_FAILED
    };

    Ok((status, Json(json!({ "set": changed }))))
}

async fn delete_key(State(store): State<Store>, Path(key): Path<String>) -> Json<Value> {
    let deleted = store.del(&[key]).await;
    Json(json!({ "deleted": deleted }))
}

async fn exists_key(State(store): State<Store>, Path(key): Path<String>) -> Json<Value> {
    let exists = store.exists(&[key]).await == 1;
    Json(json!({ "exists": exists }))
}

async fn expire_key(
    State(store): State<Store>,
    Path(key): Path<String>,
    Json(request): Json<ExpireRequest>,
) -> Json<Value> {
    let changed = store
        .expire(&key, Duration::from_secs(request.ttl_seconds))
        .await;
    Json(json!({ "updated": changed }))
}

async fn ttl_key(State(store): State<Store>, Path(key): Path<String>) -> Json<Value> {
    Json(json!({ "ttl_seconds": store.ttl(&key).await }))
}

async fn incr_key(
    State(store): State<Store>,
    Path(key): Path<String>,
    Json(request): Json<IncrRequest>,
) -> AppResult<Json<Value>> {
    let value = store.incr_by(&key, request.by.unwrap_or(1)).await?;
    Ok(Json(json!({ "value": value })))
}

async fn list_push_left(
    State(store): State<Store>,
    Path(key): Path<String>,
    Json(values): Json<Vec<Value>>,
) -> AppResult<Json<Value>> {
    let len = store.lpush(&key, values).await?;
    Ok(Json(json!({ "length": len })))
}

async fn list_push_right(
    State(store): State<Store>,
    Path(key): Path<String>,
    Json(values): Json<Vec<Value>>,
) -> AppResult<Json<Value>> {
    let len = store.rpush(&key, values).await?;
    Ok(Json(json!({ "length": len })))
}

async fn list_pop_left(
    State(store): State<Store>,
    Path(key): Path<String>,
) -> AppResult<Json<Value>> {
    Ok(Json(json!({ "value": store.lpop(&key).await? })))
}

async fn list_pop_right(
    State(store): State<Store>,
    Path(key): Path<String>,
) -> AppResult<Json<Value>> {
    Ok(Json(json!({ "value": store.rpop(&key).await? })))
}

async fn list_range(
    State(store): State<Store>,
    Path(key): Path<String>,
    Query(query): Query<RangeQuery>,
) -> AppResult<Json<Value>> {
    let values = store
        .lrange(&key, query.start.unwrap_or(0), query.stop.unwrap_or(-1))
        .await?;
    Ok(Json(json!({ "values": values })))
}

async fn hash_set(
    State(store): State<Store>,
    Path(key): Path<String>,
    Json(fields): Json<HashMap<String, Value>>,
) -> AppResult<Json<Value>> {
    let added = store.hset(&key, fields.into_iter().collect()).await?;
    Ok(Json(json!({ "added": added })))
}

async fn hash_get_all(
    State(store): State<Store>,
    Path(key): Path<String>,
) -> AppResult<Json<Value>> {
    Ok(Json(json!({ "fields": store.hgetall(&key).await? })))
}

async fn hash_get(
    State(store): State<Store>,
    Path((key, field)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    Ok(Json(json!({ "value": store.hget(&key, &field).await? })))
}

async fn hash_delete(
    State(store): State<Store>,
    Path((key, field)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let deleted = store.hdel(&key, &[field]).await?;
    Ok(Json(json!({ "deleted": deleted })))
}

async fn set_add(
    State(store): State<Store>,
    Path(key): Path<String>,
    Json(members): Json<Vec<String>>,
) -> AppResult<Json<Value>> {
    let added = store.sadd(&key, members).await?;
    Ok(Json(json!({ "added": added })))
}

async fn set_members(
    State(store): State<Store>,
    Path(key): Path<String>,
) -> AppResult<Json<Value>> {
    Ok(Json(json!({ "members": store.smembers(&key).await? })))
}

async fn set_contains(
    State(store): State<Store>,
    Path((key, member)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    Ok(Json(
        json!({ "contains": store.sismember(&key, &member).await? }),
    ))
}

async fn set_remove(
    State(store): State<Store>,
    Path((key, member)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let removed = store.srem(&key, &[member]).await?;
    Ok(Json(json!({ "removed": removed })))
}

async fn command(
    State(store): State<Store>,
    Json(request): Json<CommandRequest>,
) -> AppResult<Json<CommandResult>> {
    let command = request.command.to_ascii_lowercase();
    let args = request.args;

    let result = match command.as_str() {
        "get" => {
            need_args(&args, 1, "GET key")?;
            json!(store.get(&args[0]).await?.map(|value| value.value))
        }
        "set" => {
            need_args(&args, 2, "SET key value")?;
            let changed = store
                .set(
                    args[0].clone(),
                    json!(args[1]),
                    duration(request.ttl_seconds),
                    SetMode::Upsert,
                )
                .await?;
            json!(changed)
        }
        "del" => json!(store.del(&args).await),
        "exists" => json!(store.exists(&args).await),
        "expire" => {
            need_args(&args, 2, "EXPIRE key seconds")?;
            let seconds = parse_u64(&args[1], "seconds")?;
            json!(store.expire(&args[0], Duration::from_secs(seconds)).await)
        }
        "ttl" => {
            need_args(&args, 1, "TTL key")?;
            json!(store.ttl(&args[0]).await)
        }
        "incr" => {
            need_args(&args, 1, "INCR key")?;
            json!(store.incr_by(&args[0], 1).await?)
        }
        "decr" => {
            need_args(&args, 1, "DECR key")?;
            json!(store.incr_by(&args[0], -1).await?)
        }
        "mget" => json!(store.mget(&args).await?),
        "mset" => {
            if args.len() % 2 != 0 {
                return Err(AppError::bad_request("MSET expects key/value pairs"));
            }
            let pairs = args
                .chunks_exact(2)
                .map(|pair| (pair[0].clone(), json!(pair[1].clone())))
                .collect();
            store.mset(pairs).await?;
            json!(true)
        }
        "lpush" => {
            need_args(&args, 2, "LPUSH key value [value ...]")?;
            json!(store.lpush(&args[0], string_values(&args[1..])).await?)
        }
        "rpush" => {
            need_args(&args, 2, "RPUSH key value [value ...]")?;
            json!(store.rpush(&args[0], string_values(&args[1..])).await?)
        }
        "lpop" => {
            need_args(&args, 1, "LPOP key")?;
            json!(store.lpop(&args[0]).await?)
        }
        "rpop" => {
            need_args(&args, 1, "RPOP key")?;
            json!(store.rpop(&args[0]).await?)
        }
        "lrange" => {
            need_args(&args, 3, "LRANGE key start stop")?;
            json!(
                store
                    .lrange(
                        &args[0],
                        parse_isize(&args[1], "start")?,
                        parse_isize(&args[2], "stop")?
                    )
                    .await?
            )
        }
        "hset" => {
            need_args(&args, 3, "HSET key field value [field value ...]")?;
            if (args.len() - 1) % 2 != 0 {
                return Err(AppError::bad_request("HSET expects field/value pairs"));
            }
            let fields = args[1..]
                .chunks_exact(2)
                .map(|pair| (pair[0].clone(), json!(pair[1].clone())))
                .collect();
            json!(store.hset(&args[0], fields).await?)
        }
        "hget" => {
            need_args(&args, 2, "HGET key field")?;
            json!(store.hget(&args[0], &args[1]).await?)
        }
        "hgetall" => {
            need_args(&args, 1, "HGETALL key")?;
            json!(store.hgetall(&args[0]).await?)
        }
        "hdel" => {
            need_args(&args, 2, "HDEL key field [field ...]")?;
            json!(store.hdel(&args[0], &args[1..]).await?)
        }
        "sadd" => {
            need_args(&args, 2, "SADD key member [member ...]")?;
            json!(store.sadd(&args[0], args[1..].to_vec()).await?)
        }
        "srem" => {
            need_args(&args, 2, "SREM key member [member ...]")?;
            json!(store.srem(&args[0], &args[1..]).await?)
        }
        "smembers" => {
            need_args(&args, 1, "SMEMBERS key")?;
            json!(store.smembers(&args[0]).await?)
        }
        "sismember" => {
            need_args(&args, 2, "SISMEMBER key member")?;
            json!(store.sismember(&args[0], &args[1]).await?)
        }
        "dbsize" => json!(store.dbsize().await),
        "flushdb" => {
            store.flushdb().await;
            json!(true)
        }
        _ => return Err(AppError::bad_request(format!("unknown command: {command}"))),
    };

    Ok(Json(CommandResult { result }))
}

async fn dbsize(State(store): State<Store>) -> Json<Value> {
    Json(json!({ "keys": store.dbsize().await }))
}

async fn flushdb(State(store): State<Store>) -> Json<Value> {
    store.flushdb().await;
    Json(json!({ "ok": true }))
}

fn set_mode(nx: Option<bool>, xx: Option<bool>) -> AppResult<SetMode> {
    match (nx.unwrap_or(false), xx.unwrap_or(false)) {
        (true, true) => Err(AppError::bad_request("nx and xx are mutually exclusive")),
        (true, false) => Ok(SetMode::OnlyIfMissing),
        (false, true) => Ok(SetMode::OnlyIfPresent),
        (false, false) => Ok(SetMode::Upsert),
    }
}

fn duration(seconds: Option<u64>) -> Option<Duration> {
    seconds.map(Duration::from_secs)
}

fn need_args(args: &[String], min: usize, usage: &'static str) -> AppResult<()> {
    if args.len() < min {
        return Err(AppError::bad_request(format!(
            "not enough arguments; usage: {usage}"
        )));
    }
    Ok(())
}

fn parse_u64(value: &str, name: &str) -> AppResult<u64> {
    value
        .parse()
        .map_err(|_| AppError::bad_request(format!("{name} must be an unsigned integer")))
}

fn parse_isize(value: &str, name: &str) -> AppResult<isize> {
    value
        .parse()
        .map_err(|_| AppError::bad_request(format!("{name} must be an integer")))
}

fn string_values(values: &[String]) -> Vec<Value> {
    values.iter().map(|value| json!(value)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::{Method, Request, StatusCode},
    };
    use tower::ServiceExt;

    async fn request(method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
        let app = router(Store::default());
        let body = body.map_or_else(Body::empty, |value| Body::from(value.to_string()));

        let response = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(body)
                    .expect("request should be valid"),
            )
            .await
            .expect("router should respond");

        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body should be readable");
        let body = serde_json::from_slice(&bytes).expect("response should be JSON");

        (status, body)
    }

    async fn request_with_app(
        app: Router,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let body = body.map_or_else(Body::empty, |value| Body::from(value.to_string()));

        let response = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(body)
                    .expect("request should be valid"),
            )
            .await
            .expect("router should respond");

        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body should be readable");
        let body = serde_json::from_slice(&bytes).expect("response should be JSON");

        (status, body)
    }

    #[tokio::test]
    async fn health_endpoint_reports_ok() {
        let (status, body) = request(Method::GET, "/health", None).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "status": "ok" }));
    }

    #[tokio::test]
    async fn key_value_endpoints_support_set_get_incr_and_delete() {
        let app = router(Store::default());

        let (status, body) = request_with_app(
            app.clone(),
            Method::PUT,
            "/v1/kv/name",
            Some(json!({ "value": "Ada" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "set": true }));

        let (status, body) = request_with_app(app.clone(), Method::GET, "/v1/kv/name", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!({ "key": "name", "value": "Ada", "ttl_seconds": null })
        );

        let (status, body) = request_with_app(
            app.clone(),
            Method::PUT,
            "/v1/kv/count",
            Some(json!({ "value": "40" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "set": true }));

        let (status, body) = request_with_app(
            app.clone(),
            Method::POST,
            "/v1/kv/count/incr",
            Some(json!({ "by": 2 })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "value": 42 }));

        let (status, body) =
            request_with_app(app.clone(), Method::DELETE, "/v1/kv/name", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "deleted": 1 }));

        let (status, body) = request_with_app(app, Method::GET, "/v1/kv/name", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, json!({ "error": "key not found: name" }));
    }

    #[tokio::test]
    async fn command_endpoint_supports_redis_style_get_set_and_dbsize() {
        let app = router(Store::default());

        let (status, body) = request_with_app(
            app.clone(),
            Method::POST,
            "/v1/commands",
            Some(json!({ "command": "SET", "args": ["visits", "1"] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "result": true }));

        let (status, body) = request_with_app(
            app.clone(),
            Method::POST,
            "/v1/commands",
            Some(json!({ "command": "INCR", "args": ["visits"] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "result": 2 }));

        let (status, body) = request_with_app(
            app.clone(),
            Method::POST,
            "/v1/commands",
            Some(json!({ "command": "GET", "args": ["visits"] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "result": 2 }));

        let (status, body) = request_with_app(
            app,
            Method::POST,
            "/v1/commands",
            Some(json!({ "command": "DBSIZE" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "result": 1 }));
    }

    #[tokio::test]
    async fn collection_endpoints_cover_lists_hashes_and_sets() {
        let app = router(Store::default());

        let (status, body) = request_with_app(
            app.clone(),
            Method::PUT,
            "/v1/lists/jobs",
            Some(json!(["one", "two"])),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "length": 2 }));

        let (status, body) = request_with_app(
            app.clone(),
            Method::GET,
            "/v1/lists/jobs?start=0&stop=-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "values": ["one", "two"] }));

        let (status, body) = request_with_app(
            app.clone(),
            Method::PUT,
            "/v1/hashes/user:1",
            Some(json!({ "name": "Ada", "role": "admin" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "added": 2 }));

        let (status, body) =
            request_with_app(app.clone(), Method::GET, "/v1/hashes/user:1/name", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "value": "Ada" }));

        let (status, body) = request_with_app(
            app.clone(),
            Method::PUT,
            "/v1/sets/tags",
            Some(json!(["rust", "http", "rust"])),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "added": 2 }));

        let (status, body) = request_with_app(app, Method::GET, "/v1/sets/tags/rust", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "contains": true }));
    }
}
