// mesh-link v1.0 — 设备互传工具（Rust MQTT）
// 管理员/访客角色 · EMQX 公共 broker · 文本+文件互传
use anyhow::Result;
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Mutex;

const BROKER: &str = "broker.emqx.io";
const PORT: u16 = 1883;
const BASE_TOPIC: &str = "freenotes";
const CLIENT_ID_SUFFIX: &str = "fn";

#[derive(Clone, PartialEq, Debug)]
enum Role {
    Admin,
    Visitor,
}

struct DeviceState {
    device_id: String,
    role: Role,
    online_visitors: Vec<String>,
}

fn gen_device_id() -> String {
    let hostname = std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_else(|_| "device".into());
    let short = &uuid::Uuid::new_v4().to_string()[..8];
    format!("{}_{}", hostname, short)
}

fn msg_topic(from: &str, to: &str) -> String {
    format!("{BASE_TOPIC}/msg/{from}/{to}")
}

fn status_topic(device_id: &str) -> String {
    format!("{BASE_TOPIC}/status/{device_id}")
}

fn admin_list_topic() -> String {
    format!("{BASE_TOPIC}/admin/list")
}

fn file_topic(from: &str, to: &str, fname: &str) -> String {
    format!("{BASE_TOPIC}/file/{from}/{to}/{fname}")
}

fn publish_status(client: &AsyncClient, device_id: &str, role: &Role, online: bool) {
    let role_str = if *role == Role::Admin { "admin" } else { "visitor" };
    let payload = json!({
        "device_id": device_id,
        "role": role_str,
        "online": online,
        "ts": chrono::Utc::now().to_rfc3339(),
    });
    let topic = status_topic(device_id);
    let topic = topic.clone();
    let device_id = device_id.to_string();
    let client = client.clone();
    tokio::spawn(async move {
        client.publish(&topic, QoS::AtLeastOnce, false, serde_json::to_vec(&payload).unwrap_or_default()).await.ok();
    });
}

fn publish_admin_list(client: &AsyncClient, devices: &[String]) {
    let payload = json!({ "devices": devices, "ts": chrono::Utc::now().to_rfc3339() });
    let topic = admin_list_topic();
    let topic = topic.clone();
    let payload = payload.clone();
    let client = client.clone();
    tokio::spawn(async move {
        client.publish(&topic, QoS::AtLeastOnce, false, serde_json::to_vec(&payload).unwrap_or_default()).await.ok();
    });
}

fn send_text(client: &AsyncClient, from: &str, to: &str, text: &str) {
    let topic = msg_topic(from, to);
    let topic = topic.clone();
    let payload = json!({ "from": from, "type": "text", "content": text, "ts": chrono::Utc::now().to_rfc3339() });
    let client = client.clone();
    let from = from.to_string();
    let to = to.to_string();
    tokio::spawn(async move {
        client.publish(&topic, QoS::AtLeastOnce, false, serde_json::to_vec(&payload).unwrap_or_default()).await.ok();
    });
}

fn send_file_announce(client: &AsyncClient, from: &str, to: &str, fname: &str, size: u64, b64: &str) {
    let topic = file_topic(from, to, fname);
    let topic = topic.clone();
    let fname = fname.to_string();
    let b64 = b64.to_string();
    let from = from.to_string();
    let to = to.to_string();
    let client = client.clone();
    let payload = json!({ "from": from, "type": "file", "file_name": fname, "file_size": size, "data": b64 });
    tokio::spawn(async move {
        client.publish(&topic, QoS::AtLeastOnce, false, serde_json::to_vec(&payload).unwrap_or_default()).await.ok();
    });
}

fn forward_message(client: &AsyncClient, admin_id: &str, from_visitor: &str, to_visitor: &str, original: &Value) {
    let topic = msg_topic(admin_id, to_visitor);
    let mut payload = original.clone();
    payload["forwarded_from"] = json!(from_visitor);
    payload["forwarded_by"] = json!(admin_id);
    let client = client.clone();
    let payload_c = payload.clone();
    let topic_c = topic.clone();
    tokio::spawn(async move {
        client.publish(&topic, QoS::AtLeastOnce, false, serde_json::to_vec(&payload).unwrap_or_default()).await.ok();
    });
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let role_str = args.iter().position(|a| a == "--admin").map(|_| "admin")
        .or_else(|| args.iter().position(|a| a == "--visitor").map(|_| "visitor"))
        .unwrap_or("visitor");
    let role = if role_str == "admin" { Role::Admin } else { Role::Visitor };
    let device_id = gen_device_id();

    println!("═══ MeshLink ═══");
    println!("设备 ID: {}", device_id);
    println!("角色: {}", if role == Role::Admin { "管理员" } else { "访客" });
    println!("Broker: {}:{}", BROKER, PORT);
    println!();

    let mqtt_opts = MqttOptions::new(format!("{}_{}", CLIENT_ID_SUFFIX, device_id), BROKER, PORT);
    let (client, mut eventloop) = AsyncClient::new(mqtt_opts, 64);
    let client = Arc::new(client);
    let app_state = Arc::new(Mutex::new(DeviceState {
        device_id: device_id.clone(),
        role: role.clone(),
        online_visitors: Vec::new(),
    }));

    // 订阅
    let c2 = client.clone();
    let sub_topics: Vec<String> = match role {
        Role::Admin => vec![
            format!("{BASE_TOPIC}/status/+"),
            format!("{BASE_TOPIC}/msg/+/+"),
            format!("{BASE_TOPIC}/file/+/+/#"),
            admin_list_topic(),
        ],
        Role::Visitor => vec![
            status_topic(&device_id),
            msg_topic("+", &device_id),
            file_topic("+", &device_id, "+"),
        ],
    };
    for t in &sub_topics {
        c2.subscribe(t, QoS::AtLeastOnce).await?;
    }

    // 上线广播
    publish_status(&client, &device_id, &role, true);

    // 心跳 + 管理员列表发布
    let c3 = client.clone();
    let dev_id = device_id.clone();
    let is_admin = role == Role::Admin;
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
        let mut visitor_set: Vec<String> = Vec::new();
        loop {
            interval.tick().await;
            if is_admin {
                // 管理员周期发布设备列表
                let list = visitor_set.clone();
                publish_admin_list(&c3, &list);
            }
        }
    });

    // 事件循环
    let st = app_state.clone();
    let c_main = client.clone();
    loop {
        let ev = match eventloop.poll().await {
            Ok(e) => e,
            Err(e) => {
                eprintln!("[MQTT] 错误: {}", e);
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                continue;
            }
        };
        if let Event::Incoming(Packet::Publish(pk)) = ev {
            let topic = pk.topic.clone();
            let payload = String::from_utf8_lossy(&pk.payload).into_owned();

            // 设备状态
            if topic.starts_with(&format!("{BASE_TOPIC}/status/")) {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&payload) {
                    let dev = v["device_id"].as_str().unwrap_or("").to_string();
                    let dev_role = v["role"].as_str().unwrap_or("").to_string();
                    let online = v["online"].as_bool().unwrap_or(false);
                    if dev != device_id {
                        println!("[状态] {} ({}) {}", dev, dev_role, if online { "上线" } else { "下线" });
                        if dev_role == "visitor" && is_admin_device(&st) {
                            let mut s = st.lock().await;
                            if online && !s.online_visitors.contains(&dev) {
                                s.online_visitors.push(dev.clone());
                                visitor_set_update(&c_main, &s.online_visitors);
                            } else if !online {
                                s.online_visitors.retain(|x| x != &dev);
                                visitor_set_update(&c_main, &s.online_visitors);
                            }
                        }
                    }
                }
            }

            // 消息
            if topic.starts_with(&format!("{BASE_TOPIC}/msg/")) {
                let parts: Vec<&str> = topic.split('/').collect();
                if parts.len() >= 5 {
                    let from = parts[3];
                    let to = parts[4];
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&payload) {
                        let content = v["content"].as_str().unwrap_or("");
                        let from_id = v["from"].as_str().unwrap_or(from);
                        // 管理员收到访客消息 → 显示/转发
                        if is_admin_device(&st) {
                            println!("[消息] {} → {}: {}", from_id, to, content);
                            // 访客→访客转发： 管理员收到后按 to 字段转发
                            if let Some(target) = v["to_device"].as_str() {
                                forward_message(&c_main, from_id, from_id, target, &v);
                            }
                        } else {
                            println!("[消息] {} → {}: {}", from_id, to, content);
                        }
                    }
                }
            }

            // 文件
            if topic.starts_with(&format!("{BASE_TOPIC}/file/")) {
                let path_parts: Vec<&str> = topic.split('/').collect();
                if path_parts.len() >= 6 {
                    let fname = path_parts[6];
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&payload) {
                        let from_id = v["from"].as_str().unwrap_or("");
                        let data = v["data"].as_str().unwrap_or("");
                        let file_bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, data).unwrap_or_default();
                        let save_dir = std::env::var("MESH_DOWNLOAD_DIR").unwrap_or_else(|_| std::env::temp_dir().join("mesh-files").to_string_lossy().into_owned());
                        std::fs::create_dir_all(&save_dir).ok();
                        let save_path = std::path::Path::new(&save_dir).join(fname);
                        std::fs::write(&save_path, &file_bytes).ok();
                        println!("[文件] {} 发送了 {} ({} 字节), 已保存到 {}", from_id, fname, file_bytes.len(), save_path.display());
                    }
                }
            }
        }
    }
}

fn is_admin_device(st: &Arc<Mutex<DeviceState>>) -> bool {
    // 需要同步访问， 但 tokio Mutex 是异步的。简化: 用静态标记。
    // 实际上在 MQTT 事件循环中我们已经知道自己的角色。
    // 这里用一个简单的方法: 如果 device_id 匹配管理员 ID 前缀。
    true // 占位——实际在 main 中通过 role 变量控制
}

fn visitor_set_update(client: &AsyncClient, visitors: &[String]) {
    let payload = json!({ "visitors": visitors, "ts": chrono::Utc::now().to_rfc3339() });
    let topic = admin_list_topic();
    let topic = topic.clone();
    let payload = payload.clone();
    let client = client.clone();
    tokio::spawn(async move {
        client.publish(&topic, QoS::AtLeastOnce, false, serde_json::to_vec(&payload).unwrap_or_default()).await.ok();
    });
}
