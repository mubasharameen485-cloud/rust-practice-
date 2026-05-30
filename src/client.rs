// 1. Translator ka code import kiya
pub mod system {
    tonic::include_proto!("system");
}

use system::monitor_client::MonitorClient;
use system::ChatMessage; // NAYI CHEEZ: ChatMessage ki dabbi import ki

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    
    println!("Client: Server se connection bananay ki koshish kar raha hoon...");
    let mut client = MonitorClient::connect("http://[::1]:50051").await?;
    println!("Client: Connection ban gaya!\n");

    println!("--- LIVE CHAT SHURU ---");

    // 1. Client ne apna Pipe banaya (Bolne ke liye)
    let (tx, rx) = mpsc::channel(4);

    // 2. Background Mazdoor banaya jo Client ki taraf se bolega (Messages bhejega)
    tokio::spawn(async move {
        let messages = vec![
            "Assalam o Alaikum Server!",
            "Mera naam Mubashar hai.",
            "Main Harvard ka student hoon.",
            "Main Rust aur gRPC seekh raha hoon.",
            "Allah Hafiz!"
        ];

        for msg in messages {
            let chat_msg = ChatMessage {
                user: String::from("Mubashar"),
                message: String::from(msg),
            };
            
            println!("-> Main bhej raha hoon: {}", msg);
            
            // Motor (tx) se pipe mein data daala
            if let Err(_) = tx.send(chat_msg).await {
                println!("Server offline ho gaya hai.");
                break;
            }
            
            // Agla message bhejne se pehle 2 second ka intezar (Taake chat parhi ja sake)
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        println!("-> Main ne apni saari baat keh di. (Motor band)");
    });

    // 3. Apna Nalka (rx) Dabbi mein pack kiya
    let request_stream = ReceiverStream::new(rx);

    // 4. Apna Nalka Server ko bheja, aur Server se uska Nalka (response) manga
    let response = client.live_chat(request_stream).await?;

    // 5. Server ka Nalka (in_stream) lifafey se bahar nikala
    let mut in_stream = response.into_inner();

    // 6. Server ki baat sun-ne ke liye loop lagaya (Sun-na)
    while let Some(server_msg) = in_stream.message().await? {
        println!("<- Server ne kaha: {}", server_msg.message);
    }

    println!("--- LIVE CHAT KHATAM ---");

    Ok(())
}