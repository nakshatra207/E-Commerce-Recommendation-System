"""
Kafka consumer for processing real-time user interactions and feedback.
Handles streaming data processing for the recommendation system.
"""

import json
import logging
import asyncio
from typing import Dict, Any, Optional, List, Callable
from datetime import datetime
from dataclasses import dataclass
import kafka
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import threading
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class ProcessedInteraction:
    """Processed user interaction data."""
    user_id: str
    product_id: str
    interaction_type: str
    rating: Optional[float]
    timestamp: datetime
    session_id: Optional[str]
    device_type: Optional[str]
    processed_at: datetime


@dataclass
class ProcessedFeedback:
    """Processed recommendation feedback data."""
    user_id: str
    product_id: str
    recommendation_id: str
    feedback_type: str
    rating: Optional[float]
    timestamp: datetime
    processed_at: datetime


class InteractionConsumer:
    """Kafka consumer for user interactions."""
    
    def __init__(self, bootstrap_servers: List[str] = ['localhost:9092'],
                 topic: str = 'user-interactions', group_id: str = 'recommendation-system'):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.consumer: Optional[KafkaConsumer] = None
        self.is_initialized = False
        self.is_running = False
        self.processing_callback: Optional[Callable] = None
    
    def initialize(self) -> None:
        """Initialize Kafka consumer."""
        if self.is_initialized:
            logger.warning("Consumer already initialized")
            return
        
        try:
            logger.info("Initializing Kafka consumer...")
            
            # Create consumer configuration
            consumer_config = {
                'bootstrap_servers': self.bootstrap_servers,
                'group_id': self.group_id,
                'auto_offset_reset': 'latest',  # Start from latest messages
                'enable_auto_commit': True,
                'auto_commit_interval_ms': 1000,
                'session_timeout_ms': 30000,
                'heartbeat_interval_ms': 3000,
                'max_poll_records': 500,
                'max_poll_interval_ms': 300000,
                'value_deserializer': lambda x: json.loads(x.decode('utf-8')),
                'key_deserializer': lambda x: x.decode('utf-8') if x else None,
                'security_protocol': 'PLAINTEXT',
                'api_version': (0, 11, 5)
            }
            
            # Create consumer
            self.consumer = KafkaConsumer(self.topic, **consumer_config)
            
            # Test connection
            self.consumer.poll(timeout_ms=1000)
            
            self.is_initialized = True
            logger.info("Kafka consumer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka consumer: {e}")
            raise
    
    def set_processing_callback(self, callback: Callable[[ProcessedInteraction], None]) -> None:
        """Set callback function for processing interactions."""
        self.processing_callback = callback
    
    def start_consuming(self) -> None:
        """Start consuming messages in a separate thread."""
        if not self.is_initialized or not self.consumer:
            logger.error("Consumer not initialized")
            return
        
        if self.is_running:
            logger.warning("Consumer already running")
            return
        
        self.is_running = True
        
        # Start consumer thread
        consumer_thread = threading.Thread(target=self._consume_messages, daemon=True)
        consumer_thread.start()
        
        logger.info("Started consuming user interactions")
    
    def _consume_messages(self) -> None:
        """Consume messages from Kafka."""
        logger.info("Starting message consumption loop")
        
        try:
            while self.is_running:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        try:
                            # Process message
                            processed_interaction = self._process_interaction_message(message)
                            
                            # Call processing callback if set
                            if self.processing_callback:
                                self.processing_callback(processed_interaction)
                            else:
                                # Default processing
                                self._default_interaction_processing(processed_interaction)
                            
                        except Exception as e:
                            logger.error(f"Error processing message: {e}")
                            continue
                
                # Small delay to prevent busy waiting
                time.sleep(0.1)
                
        except Exception as e:
            logger.error(f"Error in consumption loop: {e}")
        finally:
            logger.info("Message consumption loop ended")
    
    def _process_interaction_message(self, message) -> ProcessedInteraction:
        """Process a single interaction message."""
        try:
            # Extract message data
            data = message.value
            
            # Parse timestamp
            timestamp_str = data.get('timestamp')
            if timestamp_str:
                timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            else:
                timestamp = datetime.now()
            
            # Create processed interaction
            return ProcessedInteraction(
                user_id=data['user_id'],
                product_id=data['product_id'],
                interaction_type=data['interaction_type'],
                rating=data.get('rating'),
                timestamp=timestamp,
                session_id=data.get('session_id'),
                device_type=data.get('device_type'),
                processed_at=datetime.now()
            )
            
        except Exception as e:
            logger.error(f"Error processing interaction message: {e}")
            raise
    
    def _default_interaction_processing(self, interaction: ProcessedInteraction) -> None:
        """Default processing for interactions."""
        logger.info(f"Processed interaction: {interaction.user_id} -> {interaction.product_id} "
                   f"({interaction.interaction_type})")
        
        # In a real implementation, this would:
        # 1. Update user profiles in real-time
        # 2. Trigger retraining if needed
        # 3. Update recommendation cache
        # 4. Store to database for analytics
    
    def stop_consuming(self) -> None:
        """Stop consuming messages."""
        self.is_running = False
        logger.info("Stopping message consumption")
    
    def close(self) -> None:
        """Close the consumer."""
        self.stop_consuming()
        
        if self.consumer:
            try:
                self.consumer.close()
                logger.info("Kafka consumer closed")
            except Exception as e:
                logger.error(f"Error closing consumer: {e}")
            finally:
                self.consumer = None
                self.is_initialized = False


class FeedbackConsumer:
    """Kafka consumer for recommendation feedback."""
    
    def __init__(self, bootstrap_servers: List[str] = ['localhost:9092'],
                 topic: str = 'recommendation-feedback', group_id: str = 'recommendation-system'):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.consumer: Optional[KafkaConsumer] = None
        self.is_initialized = False
        self.is_running = False
        self.processing_callback: Optional[Callable] = None
    
    def initialize(self) -> None:
        """Initialize Kafka consumer for feedback."""
        if self.is_initialized:
            logger.warning("Feedback consumer already initialized")
            return
        
        try:
            logger.info("Initializing Kafka feedback consumer...")
            
            # Create consumer configuration
            consumer_config = {
                'bootstrap_servers': self.bootstrap_servers,
                'group_id': self.group_id,
                'auto_offset_reset': 'latest',
                'enable_auto_commit': True,
                'auto_commit_interval_ms': 1000,
                'session_timeout_ms': 30000,
                'heartbeat_interval_ms': 3000,
                'max_poll_records': 500,
                'max_poll_interval_ms': 300000,
                'value_deserializer': lambda x: json.loads(x.decode('utf-8')),
                'key_deserializer': lambda x: x.decode('utf-8') if x else None,
                'security_protocol': 'PLAINTEXT',
                'api_version': (0, 11, 5)
            }
            
            self.consumer = KafkaConsumer(self.topic, **consumer_config)
            self.consumer.poll(timeout_ms=1000)
            
            self.is_initialized = True
            logger.info("Kafka feedback consumer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka feedback consumer: {e}")
            raise
    
    def set_processing_callback(self, callback: Callable[[ProcessedFeedback], None]) -> None:
        """Set callback function for processing feedback."""
        self.processing_callback = callback
    
    def start_consuming(self) -> None:
        """Start consuming feedback messages."""
        if not self.is_initialized or not self.consumer:
            logger.error("Feedback consumer not initialized")
            return
        
        if self.is_running:
            logger.warning("Feedback consumer already running")
            return
        
        self.is_running = True
        
        # Start consumer thread
        consumer_thread = threading.Thread(target=self._consume_messages, daemon=True)
        consumer_thread.start()
        
        logger.info("Started consuming recommendation feedback")
    
    def _consume_messages(self) -> None:
        """Consume feedback messages from Kafka."""
        logger.info("Starting feedback consumption loop")
        
        try:
            while self.is_running:
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        try:
                            processed_feedback = self._process_feedback_message(message)
                            
                            if self.processing_callback:
                                self.processing_callback(processed_feedback)
                            else:
                                self._default_feedback_processing(processed_feedback)
                            
                        except Exception as e:
                            logger.error(f"Error processing feedback message: {e}")
                            continue
                
                time.sleep(0.1)
                
        except Exception as e:
            logger.error(f"Error in feedback consumption loop: {e}")
        finally:
            logger.info("Feedback consumption loop ended")
    
    def _process_feedback_message(self, message) -> ProcessedFeedback:
        """Process a single feedback message."""
        try:
            data = message.value
            
            timestamp_str = data.get('timestamp')
            if timestamp_str:
                timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            else:
                timestamp = datetime.now()
            
            return ProcessedFeedback(
                user_id=data['user_id'],
                product_id=data['product_id'],
                recommendation_id=data['recommendation_id'],
                feedback_type=data['feedback_type'],
                rating=data.get('rating'),
                timestamp=timestamp,
                processed_at=datetime.now()
            )
            
        except Exception as e:
            logger.error(f"Error processing feedback message: {e}")
            raise
    
    def _default_feedback_processing(self, feedback: ProcessedFeedback) -> None:
        """Default processing for feedback."""
        logger.info(f"Processed feedback: {feedback.user_id} -> {feedback.product_id} "
                   f"({feedback.feedback_type})")
        
        # In a real implementation, this would:
        # 1. Update recommendation model weights
        # 2. Track recommendation performance
        # 3. Update user preference profiles
        # 4. Store for offline analysis
    
    def stop_consuming(self) -> None:
        """Stop consuming feedback messages."""
        self.is_running = False
        logger.info("Stopping feedback consumption")
    
    def close(self) -> None:
        """Close the feedback consumer."""
        self.stop_consuming()
        
        if self.consumer:
            try:
                self.consumer.close()
                logger.info("Kafka feedback consumer closed")
            except Exception as e:
                logger.error(f"Error closing feedback consumer: {e}")
            finally:
                self.consumer = None
                self.is_initialized = False


class StreamingDataConsumer:
    """Combined consumer for all streaming data."""
    
    def __init__(self, bootstrap_servers: List[str] = ['localhost:9092']):
        self.bootstrap_servers = bootstrap_servers
        self.interaction_consumer = InteractionConsumer(bootstrap_servers)
        self.feedback_consumer = FeedbackConsumer(bootstrap_servers)
        self.is_initialized = False
    
    def initialize(self) -> None:
        """Initialize all consumers."""
        try:
            self.interaction_consumer.initialize()
            self.feedback_consumer.initialize()
            self.is_initialized = True
            logger.info("All streaming consumers initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize streaming consumers: {e}")
            raise
    
    def set_interaction_callback(self, callback: Callable[[ProcessedInteraction], None]) -> None:
        """Set callback for interaction processing."""
        self.interaction_consumer.set_processing_callback(callback)
    
    def set_feedback_callback(self, callback: Callable[[ProcessedFeedback], None]) -> None:
        """Set callback for feedback processing."""
        self.feedback_consumer.set_processing_callback(callback)
    
    def start_consuming(self) -> None:
        """Start consuming all messages."""
        self.interaction_consumer.start_consuming()
        self.feedback_consumer.start_consuming()
        logger.info("Started consuming all streaming data")
    
    def stop_consuming(self) -> None:
        """Stop consuming all messages."""
        self.interaction_consumer.stop_consuming()
        self.feedback_consumer.stop_consuming()
        logger.info("Stopped consuming all streaming data")
    
    def close(self) -> None:
        """Close all consumers."""
        self.interaction_consumer.close()
        self.feedback_consumer.close()
        self.is_initialized = False


# Example usage and testing
if __name__ == "__main__":
    # Create consumer
    consumer = StreamingDataConsumer(['localhost:9092'])
    
    # Define processing callbacks
    def process_interaction(interaction: ProcessedInteraction):
        print(f"Processing interaction: {interaction}")
        # Add your processing logic here
    
    def process_feedback(feedback: ProcessedFeedback):
        print(f"Processing feedback: {feedback}")
        # Add your processing logic here
    
    try:
        # Initialize and start consuming
        consumer.initialize()
        consumer.set_interaction_callback(process_interaction)
        consumer.set_feedback_callback(process_feedback)
        consumer.start_consuming()
        
        # Keep running
        print("Consuming messages... Press Ctrl+C to stop")
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("Stopping consumer...")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        consumer.stop_consuming()
        consumer.close()
