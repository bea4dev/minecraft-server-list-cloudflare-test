#![allow(clippy::needless_return)]
#![allow(clippy::too_many_arguments)]

use anyhow::{anyhow, Context, Result};
use futures::future::{select, Either};
use serde::Deserialize;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use worker::{Fetch, Method, Request, Socket};

/// ───────────────────────────────────────────────────────────────────────────
///  Public struct
/// ───────────────────────────────────────────────────────────────────────────
#[derive(Debug, Clone)]
pub struct MinecraftServerInfo {
    pub host: String,
    pub port_effective: u16,  // SRV を含め実際に使ったポート
    pub resolved: SocketAddr, // 接続先 IP:port
    pub version_name: String,
    pub version_protocol: i32,
    pub players_online: i32,
    pub players_max: i32,
    pub motd: String,
}

impl MinecraftServerInfo {
    /// エントリポイント：`host` と `port(None=SRV考慮)` を指定
    pub async fn query(host: &str, port: Option<u16>) -> Result<MinecraftServerInfo> {
        // Workers 環境では IPv6 が塞がれているケースに遭遇しやすいので、まずは IPv4 優先
        let force_v4 = true;

        // 1) 接続候補を解決（SRV→A/AAAA）
        let candidates = resolve_minecraft_candidates(host, port, force_v4)
            .await
            .with_context(|| format!("DNS/SRV resolution failed for {host}"))?;
        if candidates.is_empty() {
            return Err(anyhow!("no candidates to connect"));
        }

        // 以降の I/O ソフトタイムアウト
        let op_timeout = Duration::from_secs(5);
        let per_attempt = Duration::from_secs(3);

        // Early EOF/接続即切断に強くするため、複数の protocolVersion を順に試す
        // （古い/新しいバージョンに厳しいプロキシ/プラグイン構成が存在するため）
        // 代表的な値を上から順に（新しめ→古め）。必要に応じて追加してください。
        const PROTOCOL_CANDIDATES: &[i32] = &[
            767, // 1.21.x 近辺（例）
            764, // 1.20.5/6
            763, // 1.20.3/4
            762, // 1.20.2
            760, // 1.20/1.20.1
            754, // 1.16.5
            498, // 1.14.4
            340, // 1.12.2
            47,  // 1.8.x (互換用)
        ];

        let mut last_err: Option<anyhow::Error> = None;

        // 1回だけ総当りで再試行（Early EOF/切断などに備える）
        for attempt in 0..2 {
            for &protocol_version in PROTOCOL_CANDIDATES {
                // 2) 最初に open できたアドレスへ接続（opened() に timeout）
                let (mut stream, chosen_addr) =
                    match connect_try_in_order(&candidates, per_attempt).await {
                        Ok(x) => x,
                        Err(e) => {
                            last_err = Some(e);
                            continue;
                        }
                    };

                // 3) Handshake → Status → Ping
                match fetch_status_once(
                    &mut stream,
                    host,
                    chosen_addr.port(),
                    protocol_version,
                    op_timeout,
                )
                .await
                {
                    Ok(status) => {
                        // 4) 整形
                        let motd = description_to_text(&status.description);
                        return Ok(MinecraftServerInfo {
                            host: host.to_string(),
                            port_effective: chosen_addr.port(),
                            resolved: chosen_addr,
                            version_name: status.version.name,
                            version_protocol: status.version.protocol,
                            players_online: status.players.online,
                            players_max: status.players.max,
                            motd,
                        });
                    }
                    Err(e) => {
                        // Early EOF/UnexpectedEof/connection reset 系はフォールバック継続
                        if is_transient_eof(&e) || is_conn_reset(&e) {
                            last_err = Some(e);
                            continue; // 次の protocolVersion へ
                        } else {
                            // それ以外は即エラーで返す
                            return Err(e.context(format!(
                                "handshake/status failed on {} with pv={}",
                                chosen_addr, protocol_version
                            )));
                        }
                    }
                }
            }

            // 1周やって全滅なら、候補の再解決を挟んでみる（SRV フロントの動的変更に備える）
            if attempt == 0 {
                // IPv6 も試すため 2回目は force_v4=false にして再解決（必要に応じ）
                let candidates_v6 = resolve_minecraft_candidates(host, port, false).await.ok();
                if let Some(c) = candidates_v6 {
                    if !c.is_empty() {
                        // 次ループでこれを使う
                        // （簡易に置き換え：より丁寧にするなら candidates と合成してもOK）
                        return MinecraftServerInfo::query_with_candidates(
                            host,
                            port,
                            c,
                            op_timeout,
                            per_attempt,
                        )
                        .await;
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| anyhow!("all attempts failed")))
    }

    // 上の再試行で v6 候補を渡したいときに使う内部関数
    async fn query_with_candidates(
        host: &str,
        _port: Option<u16>,
        candidates: Vec<SocketAddr>,
        op_timeout: Duration,
        per_attempt: Duration,
    ) -> Result<MinecraftServerInfo> {
        const PROTOCOL_CANDIDATES: &[i32] = &[767, 764, 763, 762, 760, 754, 498, 340, 47];
        let mut last_err: Option<anyhow::Error> = None;

        for &protocol_version in PROTOCOL_CANDIDATES {
            let (mut stream, chosen_addr) =
                match connect_try_in_order(&candidates, per_attempt).await {
                    Ok(x) => x,
                    Err(e) => {
                        last_err = Some(e);
                        continue;
                    }
                };

            match fetch_status_once(
                &mut stream,
                host,
                chosen_addr.port(),
                protocol_version,
                op_timeout,
            )
            .await
            {
                Ok(status) => {
                    let motd = description_to_text(&status.description);
                    return Ok(MinecraftServerInfo {
                        host: host.to_string(),
                        port_effective: chosen_addr.port(),
                        resolved: chosen_addr,
                        version_name: status.version.name,
                        version_protocol: status.version.protocol,
                        players_online: status.players.online,
                        players_max: status.players.max,
                        motd,
                    });
                }
                Err(e) => {
                    if is_transient_eof(&e) || is_conn_reset(&e) {
                        last_err = Some(e);
                        continue;
                    } else {
                        return Err(e.context(format!(
                            "handshake/status failed on {} with pv={}",
                            chosen_addr, protocol_version
                        )));
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| anyhow!("all attempts failed")))
    }
}

/// ───────────────────────────────────────────────────────────────────────────
///  実際の Handshake → Status → Ping を 1回分実行
/// ───────────────────────────────────────────────────────────────────────────

async fn fetch_status_once(
    stream: &mut Socket,
    host: &str,
    handshake_port: u16,
    protocol_version: i32,
    op_timeout: Duration,
) -> Result<StatusResponse> {
    // Handshake（next state = 1: status）
    let mut payload = Vec::new();
    payload.push(0x00); // packet id
    write_varint(protocol_version, &mut payload);
    write_mc_string(host, &mut payload); // Bungee 等のためホスト名文字列
    payload.extend_from_slice(&handshake_port.to_be_bytes());
    write_varint(1, &mut payload); // next state = status

    let mut packet = Vec::new();
    write_varint(payload.len() as i32, &mut packet);
    packet.extend_from_slice(&payload);
    timeout_w(op_timeout, stream.write_all(&packet)).await??;

    // Status Request (length=1, id=0x00)
    timeout_w(op_timeout, stream.write_all(&[0x01, 0x00])).await??;

    // Status Response（JSON）
    let _frame_len = timeout_w(op_timeout, read_varint(stream)).await??;
    let pid = timeout_w(op_timeout, read_varint(stream)).await??;
    if pid != 0x00 {
        return Err(anyhow!("Unexpected packet id (expected 0x00), got {pid}"));
    }
    let json_len = timeout_w(op_timeout, read_varint(stream)).await?? as usize;

    // 念のため上限（過大メモリ消費防止）
    const MAX_JSON: usize = 512 * 1024;
    if json_len > MAX_JSON {
        return Err(anyhow!("status JSON too large: {json_len} > {MAX_JSON}"));
    }

    let json_bytes = timeout_w(op_timeout, read_exact_n(stream, json_len)).await??;
    let json_text = String::from_utf8(json_bytes)?;
    let status: StatusResponse = serde_json::from_str(&json_text)?;

    // Ping（往復確認。Workers では RTT 計測より成功/失敗重視）
    let payload_time = 0_i64;
    let mut ping_payload = Vec::new();
    ping_payload.push(0x01);
    ping_payload.extend_from_slice(&payload_time.to_be_bytes());

    let mut ping_packet = Vec::new();
    write_varint(ping_payload.len() as i32, &mut ping_packet);
    ping_packet.extend_from_slice(&ping_payload);

    timeout_w(op_timeout, stream.write_all(&ping_packet)).await??;

    let _pong_frame_len = timeout_w(op_timeout, read_varint(stream)).await??;
    let pong_pid = timeout_w(op_timeout, read_varint(stream)).await??;
    if pong_pid != 0x01 {
        return Err(anyhow!(
            "Unexpected pong packet id (expected 0x01), got {pong_pid}"
        ));
    }
    let mut pong_buf = [0u8; 8];
    timeout_w(op_timeout, stream.read_exact(&mut pong_buf)).await??;
    let _pong_value = i64::from_be_bytes(pong_buf);

    Ok(status)
}

/// ───────────────────────────────────────────────────────────────────────────
///  DNS (DoH JSON) まわり
/// ───────────────────────────────────────────────────────────────────────────

#[allow(unused)]
#[derive(Debug, Deserialize)]
struct DohAnswer {
    name: String,
    #[serde(rename = "type")]
    rrtype: u32,
    #[serde(default)]
    data: String,
}

#[allow(unused)]
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DohResp {
    status: u32,
    answer: Option<Vec<DohAnswer>>,
}

/// Cloudflare DoH(JSON) に GET して JSON を返す
async fn doh_get_json(name: &str, rrtype: &str) -> Result<DohResp> {
    let url = format!(
        "https://cloudflare-dns.com/dns-query?name={}&type={}&ct=application/dns-json",
        name, rrtype
    );

    let mut req = Request::new(&url, Method::Get)?;
    req.headers_mut()?.set("accept", "application/dns-json")?;

    let mut resp = Fetch::Request(req).send().await?;
    Ok(resp.json().await?)
}

/// A/AAAA を解決
async fn doh_lookup_ip(host: &str, force_v4: bool) -> Result<Vec<IpAddr>> {
    let mut out = Vec::new();

    // A
    let a = doh_get_json(host, "A").await?;
    if let Some(ans) = a.answer {
        for a in ans {
            if a.rrtype == 1 {
                if let Ok(ip) = a.data.parse::<IpAddr>() {
                    if !force_v4 || ip.is_ipv4() {
                        out.push(ip);
                    }
                }
            }
        }
    }

    // AAAA（必要に応じ）
    if !force_v4 {
        let aaaa = doh_get_json(host, "AAAA").await?;
        if let Some(ans) = aaaa.answer {
            for a in ans {
                if a.rrtype == 28 {
                    if let Ok(ip) = a.data.parse::<IpAddr>() {
                        out.push(ip);
                    }
                }
            }
        }
    }

    Ok(out)
}

/// SRV を解決（_minecraft._tcp.）
async fn doh_lookup_srv_minecraft(
    host: &str,
) -> Result<
    Vec<(
        u16,    /*prio*/
        u16,    /*weight*/
        u16,    /*port*/
        String, /*target*/
    )>,
> {
    // SRV 名は FQDN（末尾 .）で問い合わせる方が安全
    let name = if host.ends_with('.') {
        format!("_minecraft._tcp.{}", host)
    } else {
        format!("_minecraft._tcp.{}.", host)
    };
    let resp = doh_get_json(&name, "SRV").await?;

    let mut recs = Vec::new();
    if let Some(ans) = resp.answer {
        for a in ans {
            // data 例: "10 5 25565 target.example.com."
            if a.rrtype == 33 {
                let parts: Vec<&str> = a.data.split_whitespace().collect();
                if parts.len() >= 4 {
                    let prio = parts[0].parse::<u16>().unwrap_or(0);
                    let weight = parts[1].parse::<u16>().unwrap_or(0);
                    let port = parts[2].parse::<u16>().unwrap_or(25565);
                    let mut target = parts[3].to_string();
                    if target.ends_with('.') {
                        target.pop(); // 末尾ドットを除去
                    }
                    recs.push((prio, weight, port, target));
                }
            }
        }
    }

    Ok(recs)
}

/// SRV を考慮した候補作成
async fn resolve_minecraft_candidates(
    host: &str,
    port: Option<u16>,
    force_v4: bool,
) -> Result<Vec<SocketAddr>> {
    // port 明示 → SRV 使わない
    if let Some(p) = port {
        let ips = doh_lookup_ip(host, force_v4).await?;
        return Ok(ips.into_iter().map(|ip| SocketAddr::new(ip, p)).collect());
    }

    // SRV
    if let Ok(srv) = doh_lookup_srv_minecraft(host).await {
        if !srv.is_empty() {
            let min_prio = srv.iter().map(|r| r.0).min().unwrap();
            let lowest: Vec<_> = srv.into_iter().filter(|r| r.0 == min_prio).collect();

            let mut out = Vec::new();
            for (_prio, _w, port, target) in lowest {
                let ips = doh_lookup_ip(&target, force_v4).await?;
                for ip in ips {
                    out.push(SocketAddr::new(ip, port));
                }
            }
            if !out.is_empty() {
                return Ok(out);
            }
            // SRV はあったが IP が取れない → フォールバック
        }
    }

    // デフォルト 25565
    let ips = doh_lookup_ip(host, force_v4).await?;
    Ok(ips
        .into_iter()
        .map(|ip| SocketAddr::new(ip, 25565))
        .collect())
}

/// 候補を順次トライ。`opened()` にタイムアウトを掛ける
async fn connect_try_in_order(
    addrs: &[SocketAddr],
    per_attempt: Duration,
) -> Result<(Socket, SocketAddr)> {
    let mut last_err: Option<anyhow::Error> = None;
    for addr in addrs {
        let host = addr.ip().to_string();
        let port = addr.port(); // connect は同期。opened() で Open 完了を待てる
        match Socket::builder().connect(&host, port) {
            Ok(s) => match timeout_w(per_attempt, s.opened()).await {
                Ok(Ok(_info)) => {
                    return Ok((s, *addr));
                }
                Ok(Err(e)) => {
                    last_err = Some(anyhow!("opened() failed: {e:?}"));
                }
                Err(_elapsed) => {
                    last_err = Some(anyhow!("open timeout for {}:{}", host, port));
                }
            },
            Err(e) => {
                last_err = Some(anyhow!("connect() failed for {}:{}: {e}", host, port));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow!("no addresses to try")))
}

/// ───────────────────────────────────────────────────────────────────────────
///  Protocol helpers & JSON
/// ───────────────────────────────────────────────────────────────────────────

fn write_varint(mut n: i32, out: &mut Vec<u8>) {
    loop {
        let mut temp = (n as u32 & 0b0111_1111) as u8;
        n = ((n as u32) >> 7) as i32;
        if n != 0 {
            temp |= 0b1000_0000;
        }
        out.push(temp);
        if n == 0 {
            break;
        }
    }
}

async fn read_varint<R: AsyncRead + Unpin>(r: &mut R) -> std::io::Result<i32> {
    let mut num_read = 0;
    let mut result: i32 = 0;
    loop {
        let mut buf = [0u8; 1];
        r.read_exact(&mut buf).await?;
        let byte = buf[0];
        let value = (byte & 0b0111_1111) as i32;
        result |= value << (7 * num_read);
        num_read += 1;
        if num_read > 5 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "VarInt too big",
            ));
        }
        if (byte & 0b1000_0000) == 0 {
            break;
        }
    }
    Ok(result)
}

fn write_mc_string(s: &str, out: &mut Vec<u8>) {
    let bytes = s.as_bytes();
    write_varint(bytes.len() as i32, out);
    out.extend_from_slice(bytes);
}

async fn read_exact_n<R: AsyncRead + Unpin>(r: &mut R, len: usize) -> std::io::Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    Ok(buf)
}

#[derive(Debug, Deserialize)]
struct VersionInfo {
    name: String,
    protocol: i32,
}
#[derive(Debug, Deserialize)]
struct PlayersInfo {
    max: i32,
    online: i32,
}
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Description {
    Text(String),
    Obj(serde_json::Value),
}
#[derive(Debug, Deserialize)]
struct StatusResponse {
    version: VersionInfo,
    players: PlayersInfo,
    description: Description,
}

fn description_to_text(desc: &Description) -> String {
    match desc {
        Description::Text(s) => s.clone(),
        Description::Obj(v) => extract_text(v),
    }
}
fn extract_text(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Object(map) => {
            let mut out = String::new();
            if let Some(t) = map.get("text").and_then(|x| x.as_str()) {
                out.push_str(t);
            }
            if let Some(arr) = map.get("extra").and_then(|x| x.as_array()) {
                for item in arr {
                    out.push_str(&extract_text(item));
                }
            }
            out
        }
        serde_json::Value::Array(arr) => arr.iter().map(extract_text).collect(),
        _ => String::new(),
    }
}

/// ───────────────────────────────────────────────────────────────────────────
///  タイムアウト（Tokio を使わない WASM セーフ版）
/// ───────────────────────────────────────────────────────────────────────────

pub async fn timeout_w<F, T>(dur: Duration, fut: F) -> Result<T>
where
    F: Future<Output = T>,
{
    let sleep =
        gloo_timers::future::TimeoutFuture::new(dur.as_millis().try_into().unwrap_or(u32::MAX));
    futures::pin_mut!(sleep);
    futures::pin_mut!(fut);

    match select(fut, sleep).await {
        Either::Left((out, _)) => Ok(out),
        Either::Right((_, _)) => Err(anyhow!("Time out!")), // タイムアウト
    }
}

/// ───────────────────────────────────────────────────────────────────────────
///  エラー分類（Early EOF/接続リセット系はフォールバック対象）
/// ───────────────────────────────────────────────────────────────────────────

fn is_transient_eof(e: &anyhow::Error) -> bool {
    // UnexpectedEof / "early eof" 文字列
    if let Some(ioe) = e.downcast_ref::<std::io::Error>() {
        if ioe.kind() == std::io::ErrorKind::UnexpectedEof {
            return true;
        }
    }
    let s = format!("{e:#}");
    s.to_ascii_lowercase().contains("unexpected eof")
        || s.to_ascii_lowercase().contains("early eof")
}

fn is_conn_reset(e: &anyhow::Error) -> bool {
    if let Some(ioe) = e.downcast_ref::<std::io::Error>() {
        return ioe.kind() == std::io::ErrorKind::ConnectionReset
            || ioe.kind() == std::io::ErrorKind::ConnectionAborted
            || ioe.kind() == std::io::ErrorKind::BrokenPipe;
    }
    let s = format!("{e:#}").to_ascii_lowercase();
    s.contains("connection reset") || s.contains("broken pipe") || s.contains("aborted")
}
