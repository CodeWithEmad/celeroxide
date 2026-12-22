//! Finding the Redis master through its sentinels.
//!
//! Done by hand because the redis crate connects to sentinels without a timeout. One that
//! vanished from the network would block us for minutes, right when a failover happens.

use std::time::Duration;

use redis::{Client, IntoConnectionInfo, RedisConnectionInfo};
use serde_json::Value;
use url::Url;

use super::client;
use crate::broker::Result;
use crate::broker::options::{Options, Tls};

const TIMEOUT: Duration = Duration::from_secs(1);
const DEFAULT_PORT: u16 = 26379;

pub struct Sentinels {
    clients: Vec<Client>,
    master_name: String,
    /// Login and database of the master.
    settings: RedisConnectionInfo,
    tls: Tls,
}

impl Sentinels {
    /// Like kombu: the first URL holds the credentials and database of the master, and the
    /// sentinels' own login is in the `sentinel_kwargs` option.
    pub fn new(urls: &[Url], db: i64, options: &Options, tls: Tls) -> Result<Self> {
        let master_name = options
            .text("master_name")
            .ok_or("sentinel:// needs --broker-transport-option master_name=<name>")?;
        let kwargs = options.get("sentinel_kwargs").unwrap_or_default();
        let mut login = RedisConnectionInfo::default();
        if let Some(username) = kwargs["username"].as_str() {
            login = login.set_username(username);
        }
        if let Some(password) = kwargs["password"].as_str() {
            login = login.set_password(password);
        }
        let clients = urls
            .iter()
            .map(|url| {
                let host = url.host_str().unwrap_or_default().to_owned();
                let port = url.port().unwrap_or(DEFAULT_PORT);
                let use_tls = kwargs["ssl"] == Value::Bool(true);
                client((host, port), login.clone(), use_tls.then_some(&tls))
            })
            .collect::<Result<_>>()?;

        // Parsing the URL as a Redis one decodes the percent-encoding for us.
        let mut url = urls[0].clone();
        url.set_scheme("redis").expect("both are non-special");
        url.set_query(None);
        url.set_path(&db.to_string());
        Ok(Self {
            clients,
            master_name,
            settings: url
                .as_str()
                .into_connection_info()?
                .redis_settings()
                .clone(),
            tls,
        })
    }

    pub fn master(&self) -> Result<Client> {
        let mut last_error = None;
        for sentinel in &self.clients {
            match self.ask(sentinel) {
                Ok(Some(address)) => {
                    let tls = self.tls.enabled.then_some(&self.tls);
                    return client(address, self.settings.clone(), tls);
                }
                Ok(None) => last_error = Some("it doesn't know that master".to_owned()),
                Err(e) => last_error = Some(e.to_string()),
            }
        }
        Err(format!(
            "no sentinel could tell the address of '{}', the last one said: {}",
            self.master_name,
            last_error.unwrap_or_default()
        )
        .into())
    }

    fn ask(&self, sentinel: &Client) -> redis::RedisResult<Option<(String, u16)>> {
        let mut connection = sentinel.get_connection_with_timeout(TIMEOUT)?;
        connection.set_read_timeout(Some(TIMEOUT))?;
        redis::cmd("SENTINEL")
            .arg("get-master-addr-by-name")
            .arg(&self.master_name)
            .query(&mut connection)
    }
}
