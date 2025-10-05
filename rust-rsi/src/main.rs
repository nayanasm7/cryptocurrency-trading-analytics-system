use std::collections::HashMap;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::BorrowedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout; 
use rdkafka::Message;
use serde::{Deserialize, Serialize};
use serde_json;
use tokio::time::Duration;
use futures_util::StreamExt;

#[derive(Debug, Deserialize)]
struct Trade {
    token_address: String,
    price_in_sol: f64,
}

#[derive(Debug, Serialize)]
struct EnrichedTrade {
    token_address: String,
    price_in_sol: f64,
    rsi: f64,
}

fn calculate_rsi(prices: &Vec<f64>) -> f64 {
    if prices.len() < 2 {
        return 0.0;
    }

    let mut gains = 0.0;
    let mut losses = 0.0;
    for w in prices.windows(2) {
        let change = w[1] - w[0];
        if change > 0.0 {
            gains += change;
        } else {
            losses -= change;
        }
    }

    let avg_gain = gains / prices.len() as f64;
    let avg_loss = losses / prices.len() as f64;

    if avg_loss == 0.0 {
        return 100.0;
    }

    let rs = avg_gain / avg_loss;
    100.0 - (100.0 / (1.0 + rs))
}

async fn send_to_redpanda(producer: &FutureProducer, enriched: &EnrichedTrade) {
    let payload = serde_json::to_string(enriched).unwrap();
    let record = FutureRecord::to("enriched_trades")
        .payload(&payload)
        .key(&enriched.token_address);
    let _ = producer.send(record, Timeout::After(Duration::from_secs(0))).await;
}

#[tokio::main]
async fn main() {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "redpanda:9092")
        .set("group.id", "rsi-group")
        .set("enable.partition.eof", "false")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Consumer creation failed");

    consumer.subscribe(&["trades"]).expect("Subscription failed");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "redpanda:9092")
        .create()
        .expect("Producer creation failed");

    let mut price_history: HashMap<String, Vec<f64>> = HashMap::new();
    let mut stream = consumer.stream();

    while let Some(Ok(msg)) = stream.next().await {
        let payload = match msg.payload_view::<str>() {
            Some(Ok(s)) => s,
            _ => continue,
        };

        if let Ok(trade) = serde_json::from_str::<Trade>(payload) {
            let entry = price_history.entry(trade.token_address.clone()).or_default();
            entry.push(trade.price_in_sol);

            let rsi_value = calculate_rsi(&entry);
            let enriched = EnrichedTrade {
                token_address: trade.token_address.clone(),
                price_in_sol: trade.price_in_sol,
                rsi: rsi_value,
            };

            send_to_redpanda(&producer, &enriched).await;
        }
    }
}
