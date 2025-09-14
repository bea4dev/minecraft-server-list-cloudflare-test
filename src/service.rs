use futures::future::join_all;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};
use worker::Env;

use crate::{config::ServersConfig, minecraft::MinecraftServerInfo};

static SERVERS: &str = include_str!("servers.toml");

const KV_BINDING: &str = "SERVER_STATUS";
const KEY_PLAYERS_ORDER: &str = "players_players_order"; // 少ない順
const KEY_PLAYERS_REVERSE_ORDER: &str = "players_players_reverse_order"; // 多い順
const TTL_SECS: u64 = 1200; // 20分で自動期限

pub struct Service {
    pub players_order: Vec<MinecraftServerStatus>,
    pub players_reverse_order: Vec<MinecraftServerStatus>,
}

impl Service {
    /// サーバに一斉 ping → ソート → KV へ保存
    pub async fn update_kv(env: &Env) {
        info!("Getting server status...");

        let servers_config = match ServersConfig::from_str(SERVERS) {
            Ok(config) => config,
            Err(error) => {
                warn!("Failed to read servers.toml : {}", error);
                return;
            }
        };

        let tasks = servers_config
            .servers
            .iter()
            .map(|s| async { MinecraftServerInfo::query(s.ip.as_str(), s.port).await });
        let results = join_all(tasks).await;

        let mut final_status = Vec::new();
        for (s, res) in servers_config.servers.iter().zip(results.into_iter()) {
            match res {
                Ok(status) => final_status.push(MinecraftServerStatus {
                    ip: s.ip.clone(),
                    port: status.port_effective as _,
                    icon: s.icon.clone(),
                    name: s.name.clone(),
                    description: s.description.clone(),
                    is_online: true,
                    version_name: status.version_name,
                    players_online: status.players_online,
                    players_max: status.players_max,
                }),
                Err(error) => final_status.push(MinecraftServerStatus {
                    ip: s.ip.clone(),
                    port: s.port.unwrap_or(25565) as _,
                    icon: s.icon.clone(),
                    name: s.name.clone(),
                    description: error.to_string(),
                    is_online: false,
                    version_name: String::new(),
                    players_online: 0,
                    players_max: 0,
                }),
            }
        }

        let mut asc = final_status.clone();
        asc.sort_by(|a, b| a.players_online.cmp(&b.players_online));
        let mut desc = asc.clone();
        desc.reverse();

        // KV に保存（JSON文字列で保存するのが確実）
        if let Ok(kv) = env.kv(KV_BINDING) {
            let asc_json = serde_json::to_string(&asc).unwrap();
            let desc_json = serde_json::to_string(&desc).unwrap();
            // TTL を付与（期限切れで自動消去される）
            let _ = kv
                .put(KEY_PLAYERS_ORDER, asc_json)
                .map(|builder| builder.expiration_ttl(TTL_SECS).execute())
                .unwrap()
                .await;
            let _ = kv
                .put(KEY_PLAYERS_REVERSE_ORDER, desc_json)
                .map(|builder| builder.expiration_ttl(TTL_SECS).execute())
                .unwrap()
                .await;
            info!(
                "KV updated: {} & {}",
                KEY_PLAYERS_ORDER, KEY_PLAYERS_REVERSE_ORDER
            );
        } else {
            warn!("KV binding `{}` not found", KV_BINDING);
        }

        info!("Getting status is completed!");
    }

    /// KV から読む（なければ空ベクタ）
    pub async fn read_from_kv(env: &Env) -> Self {
        let Ok(kv) = env.kv(KV_BINDING) else {
            return Self {
                players_order: Vec::new(),
                players_reverse_order: Vec::new(),
            };
        };

        let players_order = match kv.get(KEY_PLAYERS_ORDER).text().await {
            Ok(Some(text)) => serde_json::from_str(&text).unwrap_or_default(),
            _ => Vec::new(),
        };
        let players_reverse_order = match kv.get(KEY_PLAYERS_REVERSE_ORDER).text().await {
            Ok(Some(text)) => serde_json::from_str(&text).unwrap_or_default(),
            _ => Vec::new(),
        };

        Self {
            players_order,
            players_reverse_order,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MinecraftServerStatus {
    pub ip: String,
    pub port: i32,
    pub icon: String,
    pub name: String,
    pub description: String,
    pub is_online: bool,
    pub version_name: String,
    pub players_online: i32,
    pub players_max: i32,
}
