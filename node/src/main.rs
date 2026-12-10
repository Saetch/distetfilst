use std::cmp::PartialEq;
use std::fmt::{format, Display};
use std::sync::Arc;
use std::time::Duration;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use flume::Sender;
use futures::future::join_all;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use tokio::sync::{RwLock, RwLockWriteGuard};
use rand::random;
use reqwest::Client;
use rustc_hash::FxHashMap;
use serde::Serialize;
use tokio::time::{sleep, Instant};
use tower_http::follow_redirect::policy::PolicyExt;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;
use crate::Caller::Node;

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
    pub nats_client: async_nats::Client,
    pub connection_allowed: Arc<RwLock<bool>>,
    pub http_client: reqwest::Client,
    pub connection_map: Arc<RwLock<Vec<NetworkMappingDelegates>>>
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
        response = client.post(&bootstrap_target_signup).send().await.unwrap();
        println!("Retrying connection to bootstrap container ...");
    }
    let text = response.text().await.unwrap();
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

            let node_response = client.post(establish_connection).send().await.unwrap();
            println!("Response: {:?}", node_response);
            if node_response.status() != reqwest::StatusCode::OK {
                println!("Failed to establish connection to node {}", node);
                eprintln!("Status: {}", node_response.status());
                eprintln!("Content: {}", node_response.text().await.unwrap());
                continue;
            }
            connected_nodes.push(NodeInfo::new(node.to_string(), ConnectionState::Uninitialized));
        }
    }else {
        let now = std::time::Instant::now();
        let edge_nodes_request = format!("{}get_edge_nodes", bootstrap_target);
        let edge_request_response = client.get(&edge_nodes_request).send().await.unwrap();
        let text = edge_request_response.text().await.unwrap();
        let node_list = text.split(", ").collect::<Vec<&str>>();
        let random_start_index = random::<usize>() % node_list.len();
        let mut futures = FuturesUnordered::new();
        for i in 0..node_list.len() {
            let current_index = (random_start_index+i ) % node_list.len();
            let node = node_list[current_index];
            if node == host_name{
                continue;
            }
            futures.push(check_if_connection_allowed(&client, node));

        }
        let elapse = start_time.elapsed();
        let mut found = false;
        println!("Time elapsed for creating futures first: {:?}", elapsed);
        while let Some((success, name)) = futures.next().await {
            if !success{
                continue;
            }
            let medium_time = Instant::now();
            let establish_connection = String::from("http://") + &name +":3001/establish_connection/true/"+&host_name;
            let node_response = client.post(establish_connection).send().await.unwrap();
            if node_response.status() != reqwest::StatusCode::OK {
                println!("Failed to establish connection to node {}", name);
                continue;
            }
            connected_nodes.push(NodeInfo::new(name.to_string(), ConnectionState::Uninitialized));
            replaced_edge_node = name.clone();
            let node_pool_to_steal = String::from("http://") +&name+":3001/get_connections";
            let node_response = client.get(node_pool_to_steal).send().await;
            let elapse = start_time.elapsed();
            println!("Time elapsed for establishing connection to node and getting steal pool {:?}", elapse);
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
                    if let Ok(response) = node_response1 {
                        if response.status().is_success() {
                            connected_nodes.push(NodeInfo::new(node1.to_string(), ConnectionState::Uninitialized));
                            found = true;
                        }
                    }
                    if let Ok(response2) = node_response2 {
                        if response2.status().is_success() {
                            connected_nodes.push(NodeInfo::new(node2.to_string(), ConnectionState::Uninitialized));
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
            panic!("No eligible neighbor found!");
        }
    }




    // --------------
    let start_time = Instant::now();

    let nats_client = loop {
        let attempt_start = Instant::now();

        match async_nats::connect(&nats_target).await {
            Ok(client) => {
                println!(
                    "NATS connected after {:?}",
                    attempt_start.elapsed()
                );
                break client;
            }
            Err(error) => {
                eprintln!(
                    "NATS connection to {} failed after {:?}: {:?}",
                    nats_target,
                    attempt_start.elapsed(),
                    error
                );

                sleep(Duration::from_millis(250)).await;
            }
        }
    };

    println!(
        "Time elapsed for NATS configuration: {:?}",
        start_time.elapsed()
    );
    let start_time = std::time::Instant::now();
    let state = AppState {
        name: host_name.clone(),
        connected_nodes: Arc::new(RwLock::new(connected_nodes)),
        nats_client,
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
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3001").await.unwrap();
    let elapsed = start_time.elapsed();
    println!("Time elapsed for axum config: {:?}", elapsed);
    let start_time = std::time::Instant::now();
    client.post(bootstrap_target+"connection_completed/"+ &host_name+"/"+&replaced_edge_node).send().await.unwrap();
    let elapsed = start_time.elapsed();
    println!("Time elapsed for bootstrap notification: {:?}", elapsed);
    let heartbeat_loop = heartbeat_loop(&state);
    let axum_serv = axum::serve(listener, app);
    tokio::select! {
        _ = heartbeat_loop => {},
        return_value = axum_serv => { println!("{:?}", return_value); },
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
    let client = reqwest::Client::new();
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
                let text = response.text().await.unwrap();
                let mut lock = state.connected_nodes.write().await;
                for node in lock.iter_mut() {
                    if node.name == text {
                        node.connection_state = ConnectionState::Online;
                    }
                }
            },
            Err(e) => {
                let mut lock = state.connected_nodes.write().await;
                for node in lock.iter_mut() {
                    if node.name == name {
                        node.connection_state = ConnectionState::Offline;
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
        node.connection_state = ConnectionState::Online;
    }
   (StatusCode::OK, state.name).into_response()
}

async fn check_if_connection_allowed(
    client: &Client,
    node: &str,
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
        drop(lock);
        let disconnect_allowed = has_indirect_path(&state, name_connected.name.clone()).await;

        if disconnect_allowed {
            let response = state.http_client.post("http://".to_string() + &name_connected.name+":3001/disconnect_from/"+&state.name).send().await.unwrap();
            let mut lock = state.connected_nodes.write().await;

            if response.status() == StatusCode::OK{
                lock.retain(|node| (node.name) != name_connected.name);
            }
            drop(lock);
        }

    }else {
        lock.push(NodeInfo::new(name.clone(), ConnectionState::Uninitialized));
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
        lock.retain(|x| x.name != name);
        println!("Disconnecting node {}", &name);
        return Response::builder().status(StatusCode::OK).body(Body::empty()).unwrap();
    }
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
    if nodes_to_forward_to.len() == 0 {
        return vec![state.name.clone()];
    }
    let (sender, receiver) = flume::bounded(1);
    let caller = Caller::Channel(sender);
    let uuid = String::from(Uuid::new_v4());

    let mut already_visited_nodes = vec![state.name.clone()];
    let mut forwarded_nodes = Vec::new();

    for node in nodes_to_forward_to {
        if ignored_connections.contains(&node) {
            continue;
        }
        forwarded_nodes.push(node);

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
        dispatch_http_post(&state.http_client, node_connection);
    }


    let result  = receiver.recv_async().await.unwrap();
    return result;
}


async fn map_connections(state: State<AppState>, Path((uuid, caller, already_visited_nodes)): Path<(String, String, String)>) -> impl IntoResponse {
    let mut lock = state.connection_map.write().await;
    let mut already_visited_nodes = already_visited_nodes.split(",").map(|node| node.to_string()).collect::<Vec<String>>();
    let currently_connected_nodes = state.connected_nodes.read().await;
    let mut nodes_to_forward_to = Vec::new();
    println!("mapConnections");
    for node in currently_connected_nodes.iter() {
        println!("loop");
        if !already_visited_nodes.contains(&node.name) && node.connection_state == ConnectionState::Online {
            println!("success");
            nodes_to_forward_to.push(node.name.to_string());
            println!("push");
        }
    }
    println!("mapConnections");
    if nodes_to_forward_to.len() == 0 {
        let request_string= format!("http://{}:3001/reply_map_connections/{}/{}/{}", caller, uuid, state.name, state.name);
        let response = state.http_client.post(&request_string).send().await.unwrap();
        println!("Reply for mapping request sent to node {}", caller);
        let success = response.status();
        println!("Reply for mapping request to node {} was {}", caller, success);
        return Response::builder().status(success).body(Body::empty()).unwrap();
    }
    println!("mapConnections");

    let caller = Caller::Node(caller);
    let delegate = NetworkMappingDelegates{
        caller: caller.clone(),
        uuid: uuid.clone(),
        forwarded_nodes: nodes_to_forward_to.clone(),
        collected_replies: vec![],
    };
    println!("mapConnections");

    lock.push(delegate);
    already_visited_nodes.push(state.name.clone());
    drop(lock);
    println!("mapConnections");

    for node in nodes_to_forward_to {
        let node_connection = String::from("http://") +&node+":3001/map_connections/"+&uuid+"/"+&state.name.clone()+"/"+&already_visited_nodes.join(",");
        println!("Forwarding connection to node {}", node);
        state.http_client.post(&node_connection).send().await.unwrap();
    }
    println!("mapConnections");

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

                        let response = state.http_client.post(&request_string).send().await.unwrap();
                        println!("Reply for mapping request sent to node {}", caller);
                        let success = response.status();
                        println!("Reply for mapping request to node {} was {}", caller, success);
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


fn dispatch_http_post(client: &Client, url: String) {
    println!("Dispatching to url: {:?}", url);
    let client = client.clone();
    tokio::spawn(async move {
        if let Err(e) = client.post(url.clone()).send().await {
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