use std::cmp::PartialEq;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use flume::Sender;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use tokio::sync::{RwLock, RwLockWriteGuard};
use rand::random;
use reqwest::Client;
use tokio::time::{sleep, Instant};
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

type SharedNodeVector = Arc<RwLock<Vec<NodeInfo>>>;

#[derive(Debug, Clone)]
struct NetworkMappingDelegates {
    pub caller: Caller,
    pub uuid: String,
    pub forwarded_nodes: Vec<String>,
    pub collected_replies: Vec<String>,
}

#[derive(Debug,Clone)]
pub enum Caller{
    Node(String),
    Channel(Sender<Vec<String>>),
}

#[derive(Debug,Clone)]
struct NodeInfo{
    name: String,
    connection_state: ConnectionState
}

impl NodeInfo{
    fn new(name: String, connection_state: ConnectionState) -> Self{
        NodeInfo{
            name, connection_state
        }
    }
}

impl Display for NodeInfo{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Node: {} - {:?}", self.name, self.connection_state)
    }
}

#[derive(Debug,Clone, PartialEq)]
pub enum ConnectionState{
    Online,
    Offline,
    Uninitialized,
}

#[derive(Debug, Clone)]
struct AppState {
    pub name: String,
    pub connected_nodes: SharedNodeVector,
    pub observer: Observer,
    pub connection_allowed: Arc<RwLock<bool>>,
    pub http_client: reqwest::Client,
    pub connection_map: Arc<RwLock<Vec<NetworkMappingDelegates>>>
}

const OBSERVABILITY_SUBJECT: &str = "system.state";

#[derive(Debug, Clone)]
struct Observer {
    node: String,
    sender: Sender<String>,
}

impl Observer {
    fn new(node: String, nats_target: String) -> Self {
        let (sender, receiver) = flume::bounded::<String>(4096);
        tokio::spawn(async move {
            let client = loop {
                match async_nats::connect(&nats_target).await {
                    Ok(client) => break client,
                    Err(error) => {
                        eprintln!("NATS connection failed: {:?}", error);
                        sleep(Duration::from_millis(250)).await;
                    }
                }
            };
            while let Ok(event) = receiver.recv_async().await {
                if let Err(error) = client.publish(OBSERVABILITY_SUBJECT, event.into()).await {
                    eprintln!("NATS observability publish failed: {:?}", error);
                }
            }
        });
        Self { node, sender }
    }

    fn emit(&self, event: &str, detail: String) {
        let timestamp_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis();
        let message = format!("timestamp_ms={} node={:?} event={} {}", timestamp_ms, self.node, event, detail);
        if let Err(error) = self.sender.try_send(message) {
            eprintln!("NATS observability event dropped: {}", error);
        }
    }

    fn added(&self, peer: &str) {
        self.emit("connection_added", format!("peer={:?} state=Uninitialized", peer));
    }

    fn transition(&self, node: &mut NodeInfo, next: ConnectionState) {
        if node.connection_state != next {
            self.emit("connection_state_changed", format!("peer={:?} from={:?} to={:?}", node.name, node.connection_state, next));
            node.connection_state = next;
        }
    }

    fn error(&self, operation: &str, detail: impl std::fmt::Debug) {
        self.emit("error", format!("operation={} detail={:?}", operation, detail));
    }
}

#[tokio::main (flavor = "current_thread")]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_ansi(false)
        .init();
    let host_name = std::env::var("HOSTNAME").unwrap();
    let bootstrap_target = std::env::var("BOOTSTRAP_TARGET").unwrap_or("http://bootstrap_container:3000/".to_string());
    let nats_target = std::env::var("NATS_TARGET").unwrap_or("nats-seed:4222".to_string());
    let observer = Observer::new(host_name.clone(), nats_target);
    observer.emit("node_started", String::new());
    println!("Host name: {}", host_name);
    println!("Bootstrap target: {}", bootstrap_target);
    let client = reqwest::Client::new();
    let bootstrap_target_signup = bootstrap_target.clone()+"signup/"+&host_name;
    let start_time = std::time::Instant::now();
    let mut response = loop {
        let start = Instant::now();

        match client.post(&bootstrap_target_signup).send().await {
            Ok(response) => break response,
            Err(error) => {
                observer.error("bootstrap_signup", &error);
                eprintln!(
                    "[SIGNUP ERROR] After {:?}: {:?}",
                    start.elapsed(),
                    error
                );

                sleep(Duration::from_millis(250)).await;
            }
        }
    };
    while response.status() != reqwest::StatusCode::OK {
        observer.error("bootstrap_signup_status", response.status());
        response = client.post(&bootstrap_target_signup).send().await.map_err(|error| { observer.error("bootstrap_signup", &error); error }).unwrap();
        println!("Retrying connection to bootstrap container ...");
    }
    let text = response.text().await.map_err(|error| { observer.error("bootstrap_response", &error); error }).unwrap();
    observer.emit("bootstrap_registered", String::new());
    let elapsed = start_time.elapsed();
    println!("Time elapsed for bootstrap-gate: {:?}", elapsed);
    let node_list = text.split(", ").collect::<Vec<&str>>();
    let mut connected_nodes = Vec::new();
    let start_time = std::time::Instant::now();
    let mut replaced_edge_node = host_name.clone();
    if node_list.len() < 5 {
        for node in node_list {
            if node == host_name { continue; }
            let establish_connection = String::from("http://") +node+":3001/establish_connection/false/"+&host_name;
            println!("Connecting to {}", establish_connection);

            let node_response = client.post(establish_connection).send().await.map_err(|error| { observer.error("establish_connection", &error); error }).unwrap();
            println!("Response: {:?}", node_response);
            if node_response.status() != reqwest::StatusCode::OK {
                observer.error("establish_connection", (node, node_response.status()));
                println!("Failed to establish connection to node {}", node);
                eprintln!("Status: {}", node_response.status());
                eprintln!("Content: {}", node_response.text().await.unwrap());
                continue;
            }
            connected_nodes.push(NodeInfo::new(node.to_string(), ConnectionState::Uninitialized));
            observer.added(node);
        }
    }else {
        observer.emit("rewiring_setup_started", String::new());
        let now = std::time::Instant::now();
        let edge_nodes_request = format!("{}get_edge_nodes", bootstrap_target);
        let edge_request_response = client.get(&edge_nodes_request).send().await.map_err(|error| { observer.error("get_edge_nodes", &error); error }).unwrap();
        let text = edge_request_response.text().await.map_err(|error| { observer.error("get_edge_nodes_body", &error); error }).unwrap();
        let node_list = text.split(", ").collect::<Vec<&str>>();
        let random_start_index = random::<usize>() % node_list.len();
        let mut futures = FuturesUnordered::new();
        for i in 0..node_list.len() {
            let current_index = (random_start_index+i ) % node_list.len();
            let node = node_list[current_index];
            if node == host_name{
                continue;
            }
            futures.push(check_if_connection_allowed(&client, node, &observer));

        }
        let _elapse = start_time.elapsed();
        let mut found = false;
        println!("Time elapsed for creating futures first: {:?}", elapsed);
        while let Some((success, name)) = futures.next().await {
            if !success{
                continue;
            }
            let _medium_time = Instant::now();
            let establish_connection = String::from("http://") + &name +":3001/establish_connection/true/"+&host_name;
            let node_response = client.post(establish_connection).send().await.map_err(|error| { observer.error("establish_connection", &error); error }).unwrap();
            if node_response.status() != reqwest::StatusCode::OK {
                observer.error("establish_connection", (&name, node_response.status()));
                println!("Failed to establish connection to node {}", name);
                continue;
            }
            connected_nodes.push(NodeInfo::new(name.to_string(), ConnectionState::Uninitialized));
            observer.added(&name);
            replaced_edge_node = name.clone();
            let node_pool_to_steal = String::from("http://") +&name+":3001/get_connections";
            let node_response = client.get(node_pool_to_steal).send().await;
            let elapse = start_time.elapsed();
            println!("Time elapsed for establishing connection to node and getting steal pool {:?}", elapse);
            if let Err(error) = &node_response { observer.error("get_connections", (&name, error)); }
            if let Ok(response) = node_response {
                let start_time_for_checks = std::time::Instant::now();
                if let Ok(content) = response.text().await {
                    println!("Content: {:?}", content);
                    let nodes_to_steal = content.split(", ").collect::<Vec<&str>>();
                    let node1 = nodes_to_steal.get(0).unwrap();
                    let node2 = nodes_to_steal.get(1).unwrap();
                    let node1_connection = String::from("http://") +node1+":3001/establish_connection/false/"+&host_name;
                    let node2_connection = String::from("http://") +node2+":3001/establish_connection/false/"+&host_name;
                    let fut1 = client.post(node1_connection).send();
                    let fut2 = client.post(node2_connection).send();
                    let (node_response1, node_response2) = tokio::join!(fut1, fut2);
                    println!(
                        "[STEAL] {}: {:?}",
                        node1,
                        node_response1.as_ref().map(|r| r.status())
                    );

                    println!(
                        "[STEAL] {}: {:?}",
                        node2,
                        node_response2.as_ref().map(|r| r.status())
                    );
                    for (peer, result) in [(node1, &node_response1), (node2, &node_response2)] {
                        match result {
                            Err(error) => observer.error("steal_connection", (peer, error)),
                            Ok(response) if !response.status().is_success() => observer.error("steal_connection", (peer, response.status())),
                            _ => {}
                        }
                    }
                    if let Ok(response) = node_response1 {
                        if response.status().is_success() {
                            connected_nodes.push(NodeInfo::new(node1.to_string(), ConnectionState::Uninitialized));
                            observer.added(node1);
                            found = true;
                        }
                    }
                    if let Ok(response2) = node_response2 {
                        if response2.status().is_success() {
                            connected_nodes.push(NodeInfo::new(node2.to_string(), ConnectionState::Uninitialized));
                            observer.added(node2);
                            let elapsed_since_check_time = start_time_for_checks.elapsed();
                            found=true;

                            println!("Elapsed time since starting to check the results: {:?}", elapsed_since_check_time);

                        }
                    }
                    if found{
                        break;
                    }

                }
            }
            let elapsed = now.elapsed();
            println!("Time elapsed for initial nodes: {:?}", elapsed);
        }
        let elapsed = start_time.elapsed();
        println!("Time elapsed for initial node configuration: {:?}", elapsed);
        if !found{
            observer.error("initial_setup", "No eligible neighbor found!");
            panic!("No eligible neighbor found!");
        }
    }




    observer.emit("initial_setup_completed", format!("neighbors={:?} replaced_edge_node={:?}", connected_nodes, replaced_edge_node));
    let start_time = std::time::Instant::now();
    let state = AppState {
        name: host_name.clone(),
        connected_nodes: Arc::new(RwLock::new(connected_nodes)),
        observer: observer.clone(),
        connection_allowed: Arc::new(RwLock::new(true)),
        http_client: client.clone(),
        connection_map: Arc::new(RwLock::new(Vec::new())),
    };
    println!("{:?}",state.connected_nodes.read().await);
    let hn_clone = host_name.clone();
    let app = axum::Router::new()
        .route("/", get(|| async move { hn_clone }))
        .route("/establish_connection/{isAnchor}/{name}", post(establish_connection))
        .route("/get_connections", get(get_connections))
        .route("/is_connection_allowed", get(is_connection_allowed))
        .route("/disconnect_from/{name}", post(disconnect_from))
        .route("/map_connections/{uuid}/{caller}/{already_visited_nodes}", post(map_connections))
        .route("/reply_map_connections/{uuid}/{caller}/{already_visited_nodes}", post(reply_map_connections))
        .route("/connection_info", get(connection_info))
        .route("/scan_network", get(scan_network))
        .route("/heartbeat/{name}", post(heartbeat))
        .layer(TraceLayer::new_for_http())
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3001").await.map_err(|error| { observer.error("bind_listener", &error); error }).unwrap();
    let elapsed = start_time.elapsed();
    println!("Time elapsed for axum config: {:?}", elapsed);
    let start_time = std::time::Instant::now();
    client.post(bootstrap_target+"connection_completed/"+ &host_name+"/"+&replaced_edge_node).send().await.map_err(|error| { observer.error("connection_completed", &error); error }).unwrap();
    observer.emit("node_ready", String::new());
    let elapsed = start_time.elapsed();
    println!("Time elapsed for bootstrap notification: {:?}", elapsed);
    let heartbeat_loop = heartbeat_loop(&state);
    let axum_serv = axum::serve(listener, app);
    tokio::select! {
        _ = heartbeat_loop => {},
        return_value = axum_serv => {
            if let Err(error) = &return_value { observer.error("axum_server", error); }
            println!("{:?}", return_value);
        },
    }
}

async fn heartbeat_loop(state: &AppState){
    let heartbeat_duration = Duration::from_secs(5);
    let mut interval = tokio::time::interval(heartbeat_duration);
    loop {
        interval.tick().await;
        heartbeat_task(state).await;
        println!("Heartbeat task finished");
    }
}

async fn heartbeat_task(state: &AppState){
    let client = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    let heartbeat_req = ":3001/heartbeat/".to_owned() + state.name.as_str();

    let lock = state.connected_nodes.read().await;
    let mut futures = vec![];
    for node in lock.iter() {
        let actual_req = format!("http://{}{}", node.name, heartbeat_req);
        futures.push(send_with_target_name(actual_req, &client, node.name.clone()));
    }
    drop(lock);
    let responses = futures::future::join_all(futures).await;
    for response in responses{
        let (name, response) = response;
        match response {
            Ok(response)  => {
                let text = response.text().await;
                let text = match text {
                    Ok(content) => content,
                    Err(error) => {
                        state.observer.error("heartbeat_response", (&name, &error));
                        eprintln!("{:?}", error);
                        continue;
                    }
                };
                let mut lock = state.connected_nodes.write().await;
                for node in lock.iter_mut() {
                    if node.name == text {
                        state.observer.transition(node, ConnectionState::Online);
                    }
                }
            },
            Err(e) => {
                let mut lock = state.connected_nodes.write().await;
                for node in lock.iter_mut() {
                    if node.name == name {
                        if node.connection_state != ConnectionState::Offline {
                            state.observer.error("heartbeat", (&name, &e));
                        }
                        state.observer.transition(node, ConnectionState::Offline);
                    }
                }
                eprintln!("Error while sending heartbeat to node {}: {:?}", name, e);
            },
        }
    }

}

async fn send_with_target_name(actual_req: String, client: &Client, target_name: String) -> (String, Result<reqwest::Response, reqwest::Error>) {
    (target_name, client.post(actual_req).send().await)
}

async fn heartbeat(State(state): State<AppState>, Path(name): Path<String> ) -> impl IntoResponse{
    let mut lock = state.connected_nodes.write().await;
    if let Some(node) = lock.iter_mut().find(|node| node.name == name) {
        state.observer.transition(node, ConnectionState::Online);
    }
    (StatusCode::OK, state.name).into_response()
}

async fn check_if_connection_allowed(
    client: &Client,
    node: &str,
    observer: &Observer,
) -> (bool, String) {
    let start = Instant::now();

    let url = format!(
        "http://{}:3001/is_connection_allowed",
        node
    );

    let allowed = match client
        .get(&url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
    {
        Ok(response) => {
            response.status().is_success()
                && response.text().await
                .map(|s| s.trim() == "true")
                .unwrap_or(false)
        }

        Err(e) => {
            observer.error("check_connection_allowed", (node, &e));
            eprintln!(
                "[HTTP ERROR] {} after {:?}: {:?}",
                node, start.elapsed(), e
            );

            false
        }
    };

    println!(
        "[CHECK] {} took {:?}, allowed: {}",
        node, start.elapsed(), allowed
    );

    (allowed, node.to_string())
}



async fn establish_connection(State(state): State<AppState>, Path((isAnchor, name)): Path<(bool, String)>) -> impl IntoResponse {

    let mut allowed_lock = state.connection_allowed.write().await;
    if !*allowed_lock && isAnchor {
        let response = Response::builder().status(StatusCode::CONFLICT).body(Body::from("No anchor connection allowed!")).unwrap();
        return response;
    }
    if isAnchor {
        if *allowed_lock {
            state.observer.emit("anchor_permission_changed", format!("peer={:?} from=true to=false", name));
        }
        *allowed_lock = false;
    }
    drop(allowed_lock);
    let mut lock = state.connected_nodes.write().await;
    if node_info_contains(&lock, &name).await {
        println!("Already established connection to node {}", name);
        return Response::builder().status(StatusCode::CONFLICT).body(Body::from("Already established connection to node !")).unwrap();
    }
    println!("Connection to node {} established", &name);
    if lock.len() > 2 {
        let mut node_to_disconnect = random::<usize>() % lock.len();
        if lock[node_to_disconnect].name == name { node_to_disconnect += 1; };
        if node_to_disconnect==lock.len() {
            node_to_disconnect = 0;
        }

        println!("Disconnecting node {} from node {}", &lock[node_to_disconnect], &state.name);
        let name_connected = lock[node_to_disconnect].clone();
        lock.push(NodeInfo::new(name.clone(), ConnectionState::Uninitialized));
        state.observer.added(&name);
        drop(lock);
        state.observer.emit("rewiring_started", format!("new_peer={:?} old_peer={:?}", name, name_connected.name));
        let disconnect_allowed = has_indirect_path(&state, name_connected.name.clone()).await;

        if disconnect_allowed {
            let response = state.http_client.post("http://".to_string() + &name_connected.name+":3001/disconnect_from/"+&state.name).send().await.map_err(|error| { state.observer.error("rewiring_disconnect", &error); error }).unwrap();
            let mut lock = state.connected_nodes.write().await;

            if response.status() == StatusCode::OK{
                let previous_len = lock.len();
                lock.retain(|node| (node.name) != name_connected.name);
                if lock.len() != previous_len {
                    state.observer.emit("connection_removed", format!("peer={:?} reason=rewiring", name_connected.name));
                }
                state.observer.emit("rewiring_completed", format!("new_peer={:?} old_peer={:?}", name, name_connected.name));
            } else {
                state.observer.error("rewiring_disconnect", (&name_connected.name, response.status()));
            }
            drop(lock);
        } else {
            state.observer.emit("rewiring_skipped", format!("old_peer={:?} reason=no_indirect_path", name_connected.name));
        }

    }else {
        lock.push(NodeInfo::new(name.clone(), ConnectionState::Uninitialized));
        state.observer.added(&name);
        drop(lock);
    }
    heartbeat_task(&state).await;

    Response::builder().status(StatusCode::OK).body(Body::empty()).unwrap()
}

async fn has_indirect_path(state: &AppState, name_connected: String) -> bool {

    let connected_nodes_without_direct_path_to_provided_node = dispatch_network_scan(state, vec![name_connected.clone()]).await;
    connected_nodes_without_direct_path_to_provided_node.contains(&name_connected)
}

async fn disconnect_from(state: State<AppState>, Path(name): Path<String>) -> impl IntoResponse {
    println!("Connection was canceled to node {}", name);
    let mut lock = state.connected_nodes.write().await;
    if lock.len() >= 3 {
        let previous_len = lock.len();
        lock.retain(|x| x.name != name);
        if lock.len() != previous_len {
            state.observer.emit("connection_removed", format!("peer={:?} reason=disconnect_request", name));
        }
        println!("Disconnecting node {}", &name);
        return Response::builder().status(StatusCode::OK).body(Body::empty()).unwrap();
    }
    state.observer.emit("disconnect_rejected", format!("peer={:?} reason=minimum_connections", name));
    return Response::builder().status(StatusCode::LOCKED).body(Body::empty()).unwrap();
}

async fn get_connections(state: State<AppState>) -> impl IntoResponse {
    let lock = state.connected_nodes.read().await;
    println!("Current connections: {:?}", *lock);
    lock.iter().map(|info| info.name.to_string()).collect::<Vec<String>>().join(", ")
}

async fn is_connection_allowed(state: State<AppState>) -> impl IntoResponse {
    let lock = state.connection_allowed.read().await;
    format!("{:?}\n", *lock)
}
async fn dispatch_network_scan(state: &AppState, ignored_connections: Vec<String>) -> Vec<String> {
    let currently_connected_nodes = state.connected_nodes.read().await;
    let mut lock = state.connection_map.write().await;
    let mut nodes_to_forward_to = Vec::new();
    for node in currently_connected_nodes.iter() {
        if node.connection_state == ConnectionState::Online{
            nodes_to_forward_to.push(node.name.to_string());
        }
    }
    drop(currently_connected_nodes);
    if nodes_to_forward_to.len() == 0 {
        return vec![state.name.clone()];
    }
    let (sender, receiver) = flume::bounded(1);
    let caller = Caller::Channel(sender);
    let uuid = String::from(Uuid::new_v4());

    let already_visited_nodes = vec![state.name.clone()];
    let mut forwarded_nodes = Vec::new();

    for node in nodes_to_forward_to {
        if ignored_connections.contains(&node) {
            continue;
        }
        forwarded_nodes.push(node);

    }
    if forwarded_nodes.is_empty() {
        return vec![state.name.clone()];
    }
    let delegate = NetworkMappingDelegates{
        caller: caller.clone(),
        uuid: uuid.clone(),
        forwarded_nodes: forwarded_nodes.clone(),
        collected_replies: vec![],
    };
    lock.push(delegate);
    drop(lock);

    for node in forwarded_nodes {
        if ignored_connections.contains(&node) {
            continue;
        }
        let node_connection = String::from("http://") +&node+":3001/map_connections/"+&uuid+"/"+&state.name.clone()+"/"+&already_visited_nodes.join(",");
        println!("Forwarding connection to node {}", node);
        dispatch_http_post(&state.http_client, &state.observer, node_connection);
    }


    let result  = receiver.recv_async().await.unwrap();
    return result;
}


async fn map_connections(state: State<AppState>, Path((uuid, caller, already_visited_nodes)): Path<(String, String, String)>) -> impl IntoResponse {
    let currently_connected_nodes = state.connected_nodes.read().await;
    let mut lock = state.connection_map.write().await;
    let mut already_visited_nodes = already_visited_nodes.split(",").map(|node| node.to_string()).collect::<Vec<String>>();
    let mut nodes_to_forward_to = Vec::new();
    for node in currently_connected_nodes.iter() {
        if !already_visited_nodes.contains(&node.name) && node.connection_state == ConnectionState::Online {
            nodes_to_forward_to.push(node.name.to_string());
        }
    }
    drop(currently_connected_nodes);
    if nodes_to_forward_to.len() == 0 || lock.iter().any(|de| de.uuid == uuid)  {
        let request_string= format!("http://{}:3001/reply_map_connections/{}/{}/{}", caller, uuid, state.name, state.name);
        dispatch_http_post(&state.http_client, &state.observer, request_string);
        return StatusCode::OK.into_response();
    }
    let caller = Caller::Node(caller);
    let delegate = NetworkMappingDelegates{
        caller: caller.clone(),
        uuid: uuid.clone(),
        forwarded_nodes: nodes_to_forward_to.clone(),
        collected_replies: vec![],
    };
    lock.push(delegate);
    already_visited_nodes.push(state.name.clone());
    drop(lock);
    for node in nodes_to_forward_to {
        let node_connection = String::from("http://") +&node+":3001/map_connections/"+&uuid+"/"+&state.name.clone()+"/"+&already_visited_nodes.join(",");
        println!("Forwarding connection to node {}", node);
        dispatch_http_post(&state.http_client, &state.observer, node_connection);
    }
    Response::builder().status(StatusCode::OK).body(Body::empty()).unwrap()
}

async fn scan_network(State(state): State<AppState>) -> impl IntoResponse {
    let result = dispatch_network_scan(&state, Vec::default()).await;
    return (StatusCode::OK, Json(result)).into_response();
}
async fn reply_map_connections(state: State<AppState>, Path((uuid, caller, already_visited_nodes)): Path<(String, String, String)>) -> impl IntoResponse {
    let mut lock = state.connection_map.write().await;
    let mut index_to_remove = None;
    for index in 0..lock.len() {
        let delegate = &mut lock[index];
        if delegate.uuid == uuid {
            let visited_nodes = already_visited_nodes.split(",").map(|node| node.to_string()).collect::<Vec<String>>();
            delegate.collected_replies.extend(visited_nodes);
            delegate.forwarded_nodes.retain(|node| node != &caller);
            if delegate.forwarded_nodes.len() == 0 {
                println!("All replies collected for node {}", caller);
                delegate.collected_replies.push(state.name.clone());
                delegate.collected_replies.sort();
                delegate.collected_replies.dedup();

                let caller = delegate.caller.clone();
                match caller {
                    Caller::Node(caller) => {
                        let request_string= format!("http://{}:3001/reply_map_connections/{}/{}/{}", caller, uuid, state.name, delegate.collected_replies.join(","));
                        dispatch_http_post(&state.http_client, &state.observer, request_string);

                    }
                    Caller::Channel(channel) => {
                        channel.send(delegate.collected_replies.clone()).expect("Channel died?!");
                    }
                }

                index_to_remove = Some(index);
            }
            break
        }
    }
    if let Some(index) = index_to_remove {
        lock.remove(index);
    }
    drop(lock);
    Response::builder().status(StatusCode::OK).body(Body::empty()).unwrap()
}


fn dispatch_http_post(client: &Client, observer: &Observer, url: String) {
    println!("Dispatching to url: {:?}", url);
    let client = client.clone();
    let observer = observer.clone();
    tokio::spawn(async move {
        if let Err(e) = client.post(url.clone()).send().await {
            observer.error("dispatch_http_post", (&url, &e));
            eprintln!("Dispatch failed: {:?}", e);
            println!("Dispatch for url: {:?}", url);
        }
    });
}

fn dispatch_http_get(client: &Client, url: String) {
    println!("Dispatching to url: {:?}", url);
    let client = client.clone();
    tokio::spawn(async move {
        if let Err(e) = client.get(url.clone()).send().await {
            eprintln!("Dispatch failed: {:?}", e);
            println!("Dispatch for url: {:?}", url);

        }
    });
}

async fn node_info_contains(node_infos: &RwLockWriteGuard<'_, Vec<NodeInfo>>, target_name: &str) -> bool {
    node_infos.iter().any(|node| node.name == target_name)
}

async fn connection_info(State(state): State<AppState>) -> impl IntoResponse {
    let lock = state.connected_nodes.read().await;
    let mut ret = "".to_string();
    for node in lock.iter() {
        ret += format!("{} - {:?} /n", node.name, node.connection_state).as_str();
    }
    Response::builder().status(StatusCode::OK).body(Body::from(ret)).unwrap()
}
