import asyncio
import json
import logging
from abc import ABC, abstractmethod
import websockets
from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class IMessagePublisher(ABC):
    @abstractmethod
    def publish(self, topic: str, key: str, message: dict) -> None:
        pass

class IDataNormalizer(ABC):
    @abstractmethod
    def normalize(self, raw_data: str) -> dict:
        pass


class KafkaPublisher(IMessagePublisher):
    def __init__(self, bootstrap_servers: str):
        self.producer = Producer({'bootstrap.servers': bootstrap_servers})
        logger.info(f"Initialized KafkaProducer at {bootstrap_servers}")

    def publish(self, topic: str, key: str, message: dict) -> None:
        try:
            self.producer.produce(
                topic,
                key=key,
                value=json.dumps(message),
                callback=self._delivery_report
            )
            self.producer.poll(0)
        except Exception as e:
            logger.error(f"Error publishing to Kafka: {e}")

    def _delivery_report(self, err, msg):
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            pass

    def flush(self):
        self.producer.flush()


class BinanceTradeNormalizer(IDataNormalizer):
    """Normalizes raw Binance trade WebSocket payloads."""
    def normalize(self, raw_data: str) -> dict:
        """
        Binance Trade Payload Format:
        {
          "e": "trade",     // Event type
          "E": 123456789,   // Event time
          "s": "BNBBTC",    // Symbol
          "t": 12345,       // Trade ID
          "p": "0.001",     // Price
          "q": "100",       // Quantity
          "b": 88,          // Buyer order ID
          "a": 50,          // Seller order ID
          "T": 123456785,   // Trade time
          "m": true,        // Is the buyer the market maker?
          "M": true         // Ignore
        }
        """
        data = json.loads(raw_data)
        normalized = {
            "trade_id": str(data.get("t")),
            "symbol": data.get("s"),
            "price": float(data.get("p", 0.0)),
            "quantity": float(data.get("q", 0.0)),
            "timestamp": int(data.get("T", 0)),
            "is_buyer_maker": bool(data.get("m", False))
        }
        return normalized


class WebSocketIngestionClient:
    def __init__(self, uri: str, publisher: IMessagePublisher, normalizer: IDataNormalizer, topic: str):
        self.uri = uri
        self.publisher = publisher
        self.normalizer = normalizer
        self.topic = topic

    async def start(self):
        logger.info(f"Connecting to WebSocket: {self.uri}")
        async with websockets.connect(self.uri) as websocket:
            logger.info("Connected successfully.")
            try:
                async for message in websocket:
                    self._process_message(message)
            except websockets.ConnectionClosed as e:
                logger.warning(f"Connection closed: {e}. Reconnecting...")
            except Exception as e:
                logger.error(f"Unexpected error: {e}")

    def _process_message(self, message: str):
        try:
            normalized_data = self.normalizer.normalize(message)
            key = normalized_data.get("symbol", "UNKNOWN")
            self.publisher.publish(self.topic, key, normalized_data)
        except Exception as e:
            logger.error(f"Error processing message: {e}")


async def main():
    KAFKA_BROKER = "localhost:29092"
    BINANCE_WS_URI = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    KAFKA_TOPIC = "market-ticks-raw"

    publisher = KafkaPublisher(bootstrap_servers=KAFKA_BROKER)
    normalizer = BinanceTradeNormalizer()
    client = WebSocketIngestionClient(
        uri=BINANCE_WS_URI,
        publisher=publisher,
        normalizer=normalizer,
        topic=KAFKA_TOPIC
    )

    while True:
        try:
            await client.start()
            await asyncio.sleep(5)
        except KeyboardInterrupt:
            logger.info("Shutting down...")
            publisher.flush()
            break

if __name__ == "__main__":
    asyncio.run(main())
