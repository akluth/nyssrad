use crate::error::{AppError, AppResult};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct Store {
    inner: Arc<RwLock<HashMap<String, Entry>>>,
}

#[derive(Debug, Clone)]
struct Entry {
    value: DataValue,
    expires_at: Option<Instant>,
}

#[derive(Debug, Clone, PartialEq)]
enum DataValue {
    String(Value),
    List(Vec<Value>),
    Hash(HashMap<String, Value>),
    Set(BTreeSet<String>),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SetMode {
    #[default]
    Upsert,
    OnlyIfMissing,
    OnlyIfPresent,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct KeyValue {
    pub key: String,
    pub value: Value,
    pub ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CommandResult {
    pub result: Value,
}

impl Default for Store {
    fn default() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Store {
    pub async fn get(&self, key: &str) -> AppResult<Option<KeyValue>> {
        self.purge_if_expired(key).await;

        let entries = self.inner.read().await;
        let Some(entry) = entries.get(key) else {
            return Ok(None);
        };

        match &entry.value {
            DataValue::String(value) => Ok(Some(KeyValue {
                key: key.to_string(),
                value: value.clone(),
                ttl_seconds: ttl_seconds(entry.expires_at),
            })),
            _ => Err(type_error(key, "string")),
        }
    }

    pub async fn set(
        &self,
        key: impl Into<String>,
        value: Value,
        ttl: Option<Duration>,
        mode: SetMode,
    ) -> AppResult<bool> {
        let key = key.into();
        self.purge_if_expired(&key).await;

        let mut entries = self.inner.write().await;
        let exists = entries.contains_key(&key);
        let should_set = match mode {
            SetMode::Upsert => true,
            SetMode::OnlyIfMissing => !exists,
            SetMode::OnlyIfPresent => exists,
        };

        if !should_set {
            return Ok(false);
        }

        entries.insert(
            key,
            Entry {
                value: DataValue::String(value),
                expires_at: ttl.map(|duration| Instant::now() + duration),
            },
        );

        Ok(true)
    }

    pub async fn del(&self, keys: &[String]) -> usize {
        self.purge_expired().await;

        let mut entries = self.inner.write().await;
        keys.iter()
            .filter(|key| entries.remove(key.as_str()).is_some())
            .count()
    }

    pub async fn exists(&self, keys: &[String]) -> usize {
        self.purge_expired().await;

        let entries = self.inner.read().await;
        keys.iter()
            .filter(|key| entries.contains_key(key.as_str()))
            .count()
    }

    pub async fn expire(&self, key: &str, ttl: Duration) -> bool {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let Some(entry) = entries.get_mut(key) else {
            return false;
        };

        entry.expires_at = Some(Instant::now() + ttl);
        true
    }

    pub async fn ttl(&self, key: &str) -> i64 {
        self.purge_if_expired(key).await;

        let entries = self.inner.read().await;
        let Some(entry) = entries.get(key) else {
            return -2;
        };

        ttl_seconds(entry.expires_at)
            .map(|seconds| seconds as i64)
            .unwrap_or(-1)
    }

    pub async fn incr_by(&self, key: &str, by: i64) -> AppResult<i64> {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let current = match entries.get(key).map(|entry| &entry.value) {
            None => 0,
            Some(DataValue::String(value)) => parse_integer(value, key)?,
            Some(_) => return Err(type_error(key, "string")),
        };

        let next = current
            .checked_add(by)
            .ok_or_else(|| AppError::bad_request("integer overflow"))?;

        let expires_at = entries.get(key).and_then(|entry| entry.expires_at);
        entries.insert(
            key.to_string(),
            Entry {
                value: DataValue::String(json!(next)),
                expires_at,
            },
        );

        Ok(next)
    }

    pub async fn mget(&self, keys: &[String]) -> AppResult<Vec<Option<Value>>> {
        let mut values = Vec::with_capacity(keys.len());
        for key in keys {
            values.push(self.get(key).await?.map(|kv| kv.value));
        }
        Ok(values)
    }

    pub async fn mset(&self, pairs: Vec<(String, Value)>) -> AppResult<()> {
        let mut entries = self.inner.write().await;
        for (key, value) in pairs {
            entries.insert(
                key,
                Entry {
                    value: DataValue::String(value),
                    expires_at: None,
                },
            );
        }
        Ok(())
    }

    pub async fn lpush(&self, key: &str, values: Vec<Value>) -> AppResult<usize> {
        self.push_list(key, values, true).await
    }

    pub async fn rpush(&self, key: &str, values: Vec<Value>) -> AppResult<usize> {
        self.push_list(key, values, false).await
    }

    pub async fn lpop(&self, key: &str) -> AppResult<Option<Value>> {
        self.pop_list(key, true).await
    }

    pub async fn rpop(&self, key: &str) -> AppResult<Option<Value>> {
        self.pop_list(key, false).await
    }

    pub async fn lrange(&self, key: &str, start: isize, stop: isize) -> AppResult<Vec<Value>> {
        self.purge_if_expired(key).await;

        let entries = self.inner.read().await;
        let Some(entry) = entries.get(key) else {
            return Ok(Vec::new());
        };

        let DataValue::List(list) = &entry.value else {
            return Err(type_error(key, "list"));
        };

        Ok(redis_range(list, start, stop).to_vec())
    }

    pub async fn hset(&self, key: &str, fields: Vec<(String, Value)>) -> AppResult<usize> {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let entry = entries.entry(key.to_string()).or_insert_with(|| Entry {
            value: DataValue::Hash(HashMap::new()),
            expires_at: None,
        });

        let DataValue::Hash(hash) = &mut entry.value else {
            return Err(type_error(key, "hash"));
        };

        let mut added = 0;
        for (field, value) in fields {
            if !hash.contains_key(&field) {
                added += 1;
            }
            hash.insert(field, value);
        }

        Ok(added)
    }

    pub async fn hget(&self, key: &str, field: &str) -> AppResult<Option<Value>> {
        self.purge_if_expired(key).await;

        let entries = self.inner.read().await;
        let Some(entry) = entries.get(key) else {
            return Ok(None);
        };

        let DataValue::Hash(hash) = &entry.value else {
            return Err(type_error(key, "hash"));
        };

        Ok(hash.get(field).cloned())
    }

    pub async fn hgetall(&self, key: &str) -> AppResult<HashMap<String, Value>> {
        self.purge_if_expired(key).await;

        let entries = self.inner.read().await;
        let Some(entry) = entries.get(key) else {
            return Ok(HashMap::new());
        };

        let DataValue::Hash(hash) = &entry.value else {
            return Err(type_error(key, "hash"));
        };

        Ok(hash.clone())
    }

    pub async fn hdel(&self, key: &str, fields: &[String]) -> AppResult<usize> {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let Some(entry) = entries.get_mut(key) else {
            return Ok(0);
        };

        let DataValue::Hash(hash) = &mut entry.value else {
            return Err(type_error(key, "hash"));
        };

        Ok(fields
            .iter()
            .filter(|field| hash.remove(field.as_str()).is_some())
            .count())
    }

    pub async fn sadd(&self, key: &str, members: Vec<String>) -> AppResult<usize> {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let entry = entries.entry(key.to_string()).or_insert_with(|| Entry {
            value: DataValue::Set(BTreeSet::new()),
            expires_at: None,
        });

        let DataValue::Set(set) = &mut entry.value else {
            return Err(type_error(key, "set"));
        };

        Ok(members
            .into_iter()
            .filter(|member| set.insert(member.clone()))
            .count())
    }

    pub async fn srem(&self, key: &str, members: &[String]) -> AppResult<usize> {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let Some(entry) = entries.get_mut(key) else {
            return Ok(0);
        };

        let DataValue::Set(set) = &mut entry.value else {
            return Err(type_error(key, "set"));
        };

        Ok(members
            .iter()
            .filter(|member| set.remove(member.as_str()))
            .count())
    }

    pub async fn smembers(&self, key: &str) -> AppResult<Vec<String>> {
        self.purge_if_expired(key).await;

        let entries = self.inner.read().await;
        let Some(entry) = entries.get(key) else {
            return Ok(Vec::new());
        };

        let DataValue::Set(set) = &entry.value else {
            return Err(type_error(key, "set"));
        };

        Ok(set.iter().cloned().collect())
    }

    pub async fn sismember(&self, key: &str, member: &str) -> AppResult<bool> {
        self.purge_if_expired(key).await;

        let entries = self.inner.read().await;
        let Some(entry) = entries.get(key) else {
            return Ok(false);
        };

        let DataValue::Set(set) = &entry.value else {
            return Err(type_error(key, "set"));
        };

        Ok(set.contains(member))
    }

    pub async fn dbsize(&self) -> usize {
        self.purge_expired().await;
        self.inner.read().await.len()
    }

    pub async fn flushdb(&self) {
        self.inner.write().await.clear();
    }

    async fn push_list(&self, key: &str, values: Vec<Value>, left: bool) -> AppResult<usize> {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let entry = entries.entry(key.to_string()).or_insert_with(|| Entry {
            value: DataValue::List(Vec::new()),
            expires_at: None,
        });

        let DataValue::List(list) = &mut entry.value else {
            return Err(type_error(key, "list"));
        };

        if left {
            for value in values {
                list.insert(0, value);
            }
        } else {
            list.extend(values);
        }

        Ok(list.len())
    }

    async fn pop_list(&self, key: &str, left: bool) -> AppResult<Option<Value>> {
        self.purge_if_expired(key).await;

        let mut entries = self.inner.write().await;
        let Some(entry) = entries.get_mut(key) else {
            return Ok(None);
        };

        let DataValue::List(list) = &mut entry.value else {
            return Err(type_error(key, "list"));
        };

        let value = if left {
            if list.is_empty() {
                None
            } else {
                Some(list.remove(0))
            }
        } else {
            list.pop()
        };

        Ok(value)
    }

    async fn purge_if_expired(&self, key: &str) {
        let expired = {
            let entries = self.inner.read().await;
            entries.get(key).is_some_and(Entry::is_expired)
        };

        if expired {
            self.inner.write().await.remove(key);
        }
    }

    async fn purge_expired(&self) {
        let mut entries = self.inner.write().await;
        entries.retain(|_, entry| !entry.is_expired());
    }
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expires_at
            .is_some_and(|expires_at| Instant::now() >= expires_at)
    }
}

fn parse_integer(value: &Value, key: &str) -> AppResult<i64> {
    if let Some(number) = value.as_i64() {
        return Ok(number);
    }

    if let Some(text) = value.as_str() {
        return text
            .parse()
            .map_err(|_| AppError::bad_request(format!("value at '{key}' is not an integer")));
    }

    Err(AppError::bad_request(format!(
        "value at '{key}' is not an integer"
    )))
}

fn redis_range(values: &[Value], start: isize, stop: isize) -> &[Value] {
    if values.is_empty() {
        return &[];
    }

    let len = values.len() as isize;
    let start = normalize_index(start, len).clamp(0, len);
    let stop = normalize_index(stop, len).clamp(-1, len - 1);

    if start > stop {
        return &[];
    }

    &values[start as usize..=stop as usize]
}

fn normalize_index(index: isize, len: isize) -> isize {
    if index < 0 {
        len + index
    } else {
        index
    }
}

fn ttl_seconds(expires_at: Option<Instant>) -> Option<u64> {
    expires_at.map(|instant| {
        instant
            .saturating_duration_since(Instant::now())
            .as_secs()
            .max(1)
    })
}

fn type_error(key: &str, expected: &'static str) -> AppError {
    AppError::TypeMismatch {
        key: key.to_string(),
        expected,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{sleep, Duration};

    #[tokio::test]
    async fn string_values_roundtrip() {
        let store = Store::default();

        assert!(store
            .set("greeting", json!("hello"), None, SetMode::Upsert)
            .await
            .unwrap());

        let value = store.get("greeting").await.unwrap().unwrap();
        assert_eq!(value.value, json!("hello"));
    }

    #[tokio::test]
    async fn ttl_expires_keys() {
        let store = Store::default();

        store
            .set(
                "short",
                json!("lived"),
                Some(Duration::from_millis(5)),
                SetMode::Upsert,
            )
            .await
            .unwrap();

        sleep(Duration::from_millis(20)).await;
        assert_eq!(store.get("short").await.unwrap(), None);
        assert_eq!(store.ttl("short").await, -2);
    }

    #[tokio::test]
    async fn increments_preserve_ttl() {
        let store = Store::default();

        store
            .set(
                "count",
                json!("1"),
                Some(Duration::from_secs(30)),
                SetMode::Upsert,
            )
            .await
            .unwrap();

        assert_eq!(store.incr_by("count", 2).await.unwrap(), 3);
        assert!(store.ttl("count").await > 0);
    }

    #[tokio::test]
    async fn list_range_uses_redis_indexes() {
        let store = Store::default();

        store
            .rpush("items", vec![json!("a"), json!("b"), json!("c")])
            .await
            .unwrap();

        assert_eq!(
            store.lrange("items", 0, -1).await.unwrap(),
            vec![json!("a"), json!("b"), json!("c")]
        );
        assert_eq!(store.lrange("items", 1, 1).await.unwrap(), vec![json!("b")]);
    }

    #[tokio::test]
    async fn set_members_are_unique() {
        let store = Store::default();

        assert_eq!(
            store
                .sadd("tags", vec!["rust".into(), "rust".into(), "http".into()])
                .await
                .unwrap(),
            2
        );
        assert!(store.sismember("tags", "rust").await.unwrap());
    }
}
