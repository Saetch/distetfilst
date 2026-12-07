use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use axum::{
    routing::get,
    Router,
};
use axum::extract::{Path, State};
use axum::routing::post;
use rustc_hash::FxHashSet;
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore};
use tokio::time::Instant;

type SharedNodeSet = Arc<RwLock<FxHashSet<String>>>;


#[derive(Debug, Clone)]
pub struct AppState {
    pub connected_nodes: SharedNodeSet,
    pub edge_nodes: SharedNodeSet,
    pub counter: Arc<RwLock<u64>>,
    pub ongoing_connection_name: Arc<RwLock<String>>,
    pub connection_ongoing: Arc<Semaphore>,
    pub connection_permit: Arc<RwLock<Option<OwnedSemaphorePermit>>>,
    pub current_connection_start_time: Arc<RwLock<Option<Instant>>>,
}

#[tokio::main]
async fn main() {
    let state = AppState {
        connected_nodes: Arc::new(RwLock::new(  FxHashSet::default() )),
        edge_nodes: Arc::new(RwLock::new(FxHashSet::default() )),
        counter: Arc::new(RwLock::new(0)),
        ongoing_connection_name: Arc::new(RwLock::new(String::default())),
        connection_ongoing: Arc::new(Semaphore::new(1)),
        connection_permit: Arc::new(RwLock::new(None)),
        current_connection_start_time: Arc::new(RwLock::new(None)),
    };
    // build our application with a single route
    let app = Router::new()
        .route("/", get(hello_world))
        .route("/signup/{name}", post(signup))
        .route("/delete_node/{name}", post(delete_node))
        .route("/connection_completed/{name}/{old_edge_name}", post(connection_completed))
        .route("/get_all_connections", get(get_all_connections))
        .route("/get_edge_nodes", get(get_edge_nodes))
        .with_state(state);

    // run our app with hyper, listening globally on port 3000
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn hello_world(State(state): State<AppState>) -> String {
    let mut lock = state.counter.write().await;
    *lock += 1;
    let mut result = "".to_string();
    for node in state.connected_nodes.read().await.iter() {
        if !result.is_empty(){
            result.push_str(", ");
        }
        result.push_str(&node);
    }
    result
}

async fn signup(State(mut state): State<AppState>, Path(name): Path<String>) -> String {
    if state.ongoing_connection_name.read().await.contains(&name) {
        state.connection_permit.write().await.take();
    }
    let sem = state.connection_ongoing.acquire_owned().await.unwrap();
    *state.connection_permit.write().await = Some(sem);
    let mut time_lock = state.current_connection_start_time.write().await;
    *time_lock = Some(Instant::now());
    let mut lock = state.connected_nodes.write().await;
    lock.insert(name.clone());
    let mut result = "".to_string();
    //return all entries
    for item in lock.iter() {
        if !result.is_empty() {
            result.push_str(", ");
        }
        result.push_str(item);
    }
    println!("Beginning connection for {}", &name);

    let mut lock = state.ongoing_connection_name.write().await;
    *lock= name;
    result
}

async fn connection_completed(state: State<AppState>, Path((name, old_edge_name)): Path<(String, String)>) -> String {
    println!("Connection completed: {}", name);

    if state.connected_nodes.read().await.contains(&name) {
        state.connection_permit.write().await.take();
        let elapsed = Instant::now().duration_since(state.current_connection_start_time.read().await.unwrap());
        println!("Elapsed time: {}s", elapsed.as_secs());
        let mut lock = state.edge_nodes.write().await;
        if name != old_edge_name{
            lock.remove(&old_edge_name);
        }
        lock.insert(name.clone());
        return "success".to_string();
    }
    "failure".to_string()
}

async fn get_edge_nodes(state: State<AppState>) -> String {
    let lock = state.edge_nodes.read().await;
    let mut all = Vec::new();
    for node in lock.iter() {
        all.push(node.clone());
    }
    all.join(", ")
}

async fn delete_node(State(state): State<AppState>, Path(name): Path<String>) -> String {
    let mut lock = state.connected_nodes.write().await;
    lock.retain(|n| n != &name);
    let mut result = "".to_string();
    for item in lock.iter() {
        if !result.is_empty() {
            result.push_str(", ");
        }
        result.push_str(item);
    }
    result
}

async fn get_all_connections(State(state): State<AppState>) -> String {
    let mut connections_vec = Vec::new();
    let mut lock = state.connected_nodes.read().await;
    for node in lock.iter() {
        let node_request = String::from("http://") +node+":3001/get_connections";
        let client = reqwest::Client::new();
        let replies = client.get(node_request).send().await.unwrap().text().await.unwrap();
        for reply in replies.split(", ") {
            connections_vec.push(node.to_owned() + " - " + reply);
        }
    }
    connections_vec.join("\n")
}