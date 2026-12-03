use std::sync::Arc;
use std::time::Duration;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::future::join_all;
use tokio::sync::RwLock;
use rand::random;
use reqwest::Client;
use tokio::time::sleep;

type SharedStringVector = Arc<RwLock<Vec<String>>>;
#[derive(Debug, Clone)]
struct AppState {
    pub name: String,
    pub connected_nodes: SharedStringVector,
    pub nats_client: async_nats::Client,
    pub connection_allowed: Arc<RwLock<bool>>,
    pub http_client: reqwest::Client,
}

#[tokio::main]
async fn main() {
    let host_name = std::env::var("HOSTNAME").unwrap();
    let bootstrap_target = std::env::var("BOOTSTRAP_TARGET").unwrap_or("http://bootstrap_container:3000/".to_string());
    let nats_target = std::env::var("NATS_TARGET").unwrap_or("nats-seed:4222".to_string());
    println!("Host name: {}", host_name);
    println!("Bootstrap target: {}", bootstrap_target);
    let client = reqwest::Client::new();
    let bootstrap_target_signup = bootstrap_target.clone()+"signup/"+&host_name;
    let mut response = client.post(&bootstrap_target_signup).timeout(Duration::from_secs(15)).send().await;
    while let Err(_) = response {
        println!("Retrying signup request");
        response = client.post(&bootstrap_target_signup).timeout(Duration::from_secs(5)).send().await;
    }
    let mut response = response.unwrap();
    while response.status() != reqwest::StatusCode::OK {
        response = client.post(&bootstrap_target_signup).send().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        println!("Retrying connection to bootstrap container ...");
    }
    let text = response.text().await.unwrap();
    let node_list = text.split(", ").collect::<Vec<&str>>();
    let mut connected_nodes = Vec::new();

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
            connected_nodes.push(node.to_string());
        }
    }else {
        let random_start_index = random::<usize>() % node_list.len();
        let mut futures_vec = Vec::new();
        for i in 0..node_list.len() {
            let current_index = (random_start_index+i ) % node_list.len();
            let node = node_list[current_index];
            if node == host_name{
                continue;
            }
            futures_vec.push(check_if_connection_allowed(&client, node));

        }

        let results = join_all(futures_vec).await;
        for (success, name) in results {
            if success{
                let establish_connection = String::from("http://") + &name +":3001/establish_connection/true/"+&host_name;
                let node_response = client.post(establish_connection).send().await.unwrap();
                if node_response.status() != reqwest::StatusCode::OK {
                    println!("Failed to establish connection to node {}", name);
                    continue;
                }
                connected_nodes.push(name.to_string());
                let node_pool_to_steal = String::from("http://") +&name+":3001/get_connections";
                let node_response = client.get(node_pool_to_steal).send().await;
                if let Ok(response) = node_response {
                    if let Ok(content) = response.text().await {
                        println!("Content: {:?}", content);
                        let nodes_to_steal = content.split(", ").collect::<Vec<&str>>();
                        let node1 = nodes_to_steal.get(0).unwrap();
                        let node2 = nodes_to_steal.get(1).unwrap();
                        let node1_connection = String::from("http://") +node1+":3001/establish_connection/false/"+&host_name;
                        let node2_connection = String::from("http://") +node2+":3001/establish_connection/false/"+&host_name;
                        let fut1 = client.get(node1_connection).send();
                        let fut2 = client.get(node2_connection).send();
                        let (node_response1, node_response2) = tokio::join!(fut1, fut2);
                        if let Ok(response) = node_response1 {
                            if let Ok(response2) = node_response2 {

                                connected_nodes.push(node1.to_string());
                                connected_nodes.push(node2.to_string());
                                break;
                            }

                        }
                    }
                }
            }
        }
    }




    // --------------
    let mut nats_client = async_nats::connect(&nats_target).await;
    while nats_client.is_err() {
        println!("Failed to connect to nats {}, retrying ... ", nats_target);
        nats_client = async_nats::connect(&nats_target).await;
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
    let nats_client = nats_client.unwrap();
    let state = AppState {
        name: host_name.clone(),
        connected_nodes: Arc::new(RwLock::new(connected_nodes)),
        nats_client,
        connection_allowed: Arc::new(RwLock::new(true)),
        http_client: client.clone(),
    };
    println!("{:?}",state.connected_nodes.read().await);
    let hn_clone = host_name.clone();
    let app = axum::Router::new()
        .route("/", get(|| async move { hn_clone }))
        .route("/establish_connection/{isAnchor}/{name}", post(establish_connection))
        .route("/get_connections", get(get_connections))
        .route("/is_connection_allowed", get(is_connection_allowed))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3001").await.unwrap();
    client.post(bootstrap_target+"connection_completed/"+ &host_name).send().await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn check_if_connection_allowed(client: &Client, node:&str) -> (bool, String) {
    let is_connection_allowed = String::from("http://") +node+":3001/is_connection_allowed";
    let mut node_response = client.get(&is_connection_allowed).send().await;
    let mut i = 0;
    while node_response.is_err() && i < 5 {
        sleep(Duration::from_secs(5)).await;
        i += 1;
        node_response = client.get(&is_connection_allowed).send().await;
    }
    let node_response = node_response.unwrap();
    println!("Response: {:?}", node_response);
    if let Ok(response) = node_response.text().await {
        println!("Response: {:?}", response);
        let parse = response.trim().parse();
        let mut connection_allowed = false;
        match parse {
            Ok(content) => {
                connection_allowed = content
            }
            Err(e) => { eprintln!("Failed to parse node response for allowed connection {}: {}", node, e); }
        }
        return (connection_allowed, node.to_string());
    }
    (false, node.to_string())
}

async fn establish_connection(state: State<AppState>, Path((isAnchor, name)): Path<(bool, String)>) -> impl IntoResponse {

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
    if lock.contains(&name) {
        println!("Already established connection to node {}", name);
        return Response::builder().status(StatusCode::CONFLICT).body(Body::from("Already established connection to node !")).unwrap();
    }
    println!("Connection to node {} established", &name);
    if lock.len() > 2 {
        let mut node_to_disconnect = random::<usize>() % lock.len();
        if lock[node_to_disconnect] == name { node_to_disconnect += 1; };
        if node_to_disconnect==lock.len() {
            node_to_disconnect = 0;
        }
        println!("Disconnecting node {} from node {}", &lock[node_to_disconnect], &name);
        state.http_client.post("http://".to_string() + &lock[node_to_disconnect]+":3001/disconnect_from/"+&state.name).send().await.unwrap();
        lock.remove(node_to_disconnect);
    }
    lock.push(name);
    Response::builder().status(StatusCode::OK).body(Body::empty()).unwrap()
}

async fn get_connections(state: State<AppState>) -> impl IntoResponse {
    let lock = state.connected_nodes.read().await;
    println!("Current connections: {:?}", *lock);
    lock.join(", ")
}

async fn is_connection_allowed(state: State<AppState>) -> impl IntoResponse {
    let lock = state.connection_allowed.read().await;
    format!("{:?}\n", *lock)
}
