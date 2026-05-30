// 1. Translator ka generate kiya hua code yahan lana
pub mod system {
    tonic::include_proto!("system");
}

// 2. Zaroori tools ko import karna
use system::monitor_server::{Monitor, MonitorServer};
use system::{ServerInfo, StatusRequest, ServerLog, SensorReading, UploadSummary,ChatMessage}; 
use tonic::{transport::Server, Request, Response, Status};

// Streaming ke liye zaroori tools
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

// 3. Hamara Worker (Struct)
#[derive(Default)]
pub struct MyMonitorServer;

// 4. Worker ko saaray kaam (Functions) sikhana
#[tonic::async_trait]
impl Monitor for MyMonitorServer {
    
    // ==========================================
    // FUNCTION 1: Unary (Ek Request, Ek Response)
    // ==========================================
    async fn get_server_status(
        &self,
        request: Request<StatusRequest>,
    ) -> Result<Response<ServerInfo>, Status> {
        
        let req_data = request.into_inner();
        println!("[Unary] Request aayi region: {} ke liye", req_data.region);

        let reply = ServerInfo {
            server_name: String::from("Harvard-Main-Server"),
            active_users: 1500,
            is_online: true,
        };

        Ok(Response::new(reply))
    }

    // ==========================================
    // FUNCTION 2: Server Streaming (Server lagataar bhejega)
    // ==========================================
    type WatchServerLogsStream = ReceiverStream<Result<ServerLog, Status>>;

    async fn watch_server_logs(
        &self,
        _request: Request<StatusRequest>, // '_' lagaya kyunke hum isko use nahi kar rahe
    ) -> Result<Response<Self::WatchServerLogsStream>, Status> {
        
        println!("\n[Server Streaming] Client ne Live Logs ki request ki hai!");

        let (tx, rx) = mpsc::channel(4);

        tokio::spawn(async move {
            for i in 1..=5 {
                let log = ServerLog {
                    log_message: format!("Log {}: Server bilkul theek chal raha hai...", i),
                };
                
                if let Err(_) = tx.send(Ok(log)).await {
                    println!("Client ne connection tor diya hai.");
                    break; 
                }
                
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            println!("[Server Streaming] Server ne apna data bhejna khatam kar diya.");
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    // ==========================================
    // FUNCTION 3: Client Streaming (Client lagataar bhejega, Server jama karega)
    // ==========================================
    async fn upload_sensor_data(
        &self,
        request: Request<tonic::Streaming<SensorReading>>,
    ) -> Result<Response<UploadSummary>, Status> {
        
        println!("\n[Client Streaming] Client ne data bhejna shuru kar diya hai...");

        let mut stream = request.into_inner();
        let mut count = 0;

        // Tanki ka dhakkan khola aur intezar shuru kiya
        while let Some(reading) = stream.message().await? {
            println!(
                "   -> Server ko reading mili: Sensor ID '{}' | Temperature: {}°C", 
                reading.sensor_id, reading.temperature
            );
            count += 1;
        }

        println!("[Client Streaming] Client ne data bhejna band kar diya. Total readings: {}", count);

        // Rasheed (Summary) tayyar ki
        let summary = UploadSummary {
            total_readings_received: count,
            message: String::from("Shukriya! Saara data successfully jama ho gaya hai."),
        };

        Ok(Response::new(summary))
    }

// ==========================================
    // FUNCTION 4: Bidirectional Streaming (Live Chat)
    // ==========================================
    
    // 1. Rust ko batana ke humara Output Nalka kis type ka hoga
    type LiveChatStream = ReceiverStream<Result<ChatMessage, Status>>;

    async fn live_chat(
        &self,
        // Dhiyaan do: Request ke andar Input Nalka (Streaming) aa raha hai
        request: Request<tonic::Streaming<ChatMessage>>,
    ) -> Result<Response<Self::LiveChatStream>, Status> {
        
        println!("\n[Live Chat] Client ne Chat shuru kar di hai!");

        // 2. Client ka Input Nalka (Tanki) khola
        let mut in_stream = request.into_inner();

        // 3. Apna Output Pipe banaya (Capacity 4)
        let (tx, rx) = mpsc::channel(4);

        // 4. Ek background mazdoor lagaya jo dono nalkon ko sambhalega
        tokio::spawn(async move {
            
            // 5. Mazdoor Client ki Tanki ke paas khara hai aur intezar kar raha hai
            while let Some(client_msg) = in_stream.message().await.unwrap_or(None) {
                
                println!("Client ({}): {}", client_msg.user, client_msg.message);

                // 6. Server ne apna Jawab tayyar kiya
                let reply = ChatMessage {
                    user: String::from("Harvard-Server"),
                    message: format!("Maine tumhara message parh liya hai: '{}'", client_msg.message),
                };

                // 7. Jawab ko Motor (tx) ke zariye Output Pipe mein daal diya
                if let Err(_) = tx.send(Ok(reply)).await {
                    println!("[Live Chat] Client ne chat band kar di.");
                    break; // Agar Client chala gaya toh loop tod do
                }
            }
            println!("[Live Chat] Chat Session khatam ho gaya.");
        });

        // 8. Apna Nalka (rx) Dabbi mein pack kiya aur Client ko bhej diya
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}
// 5. Server ko Internet par Live karna
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::1]:50051".parse().unwrap();
    let monitor_service = MyMonitorServer::default();
    
    println!("Gajab! Server start ho raha hai is address par: {}", addr);
    
    Server::builder()
        .add_service(MonitorServer::new(monitor_service))
        .serve(addr)
        .await?;
        
    Ok(())
}