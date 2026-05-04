"""
Kafka producer for real-time user interactions and feedback.
Handles streaming data to recommendation system.
"""

import json
import logging
import asyncio
from typing import Dict, Any, Optional, List
from datetime import datetime
from dataclasses import asdict
import kafka
from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class InteractionProducer:
    """Kafka producer for user interactions."""
    
    def __init__(self, bootstrap_servers: List[str] = ['localhost:9092'],
                 topic: str = 'user-interactions'):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.producer: Optional[KafkaProducer] = None
        self.is_initialized = False
    
    def initialize(self) -> None:
        """Initialize Kafka producer."""
        if self.is_initialized:
            logger.warning("Producer already initialized")
            return
        
        try:
            logger.info("Initializing Kafka producer...")
            
            # Create producer configuration
            producer_config = {
                'bootstrap_servers': self.bootstrap_servers,
                'value_serializer': lambda x: json.dumps(x, default=str).encode('utf-8'),
                'key_serializer': lambda x: x.encode('utf-8') if x else None,
                'acks': 'all',  # Wait for all replicas
                'retries': 3,
                'retry_backoff_ms': 100,
                'batch_size': 16384,
                'linger_ms': 5,
                'buffer_memory': 33554432,
                'compression_type': 'snappy',
                'max_request_size': 1048576,
                'security_protocol': 'PLAINTEXT',  # Use SSL in production
                'api_version': (0, 11, 5)
            }
            
            # Create producer
            self.producer = KafkaProducer(**producer_config)
            
            # Test connection
            self.producer.bootstrap_connected()
            
            self.is_initialized = True
            logger.info("Kafka producer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise
    
    def send_interaction(self, interaction_data: Dict[str, Any]) -> bool:
        """Send user interaction to Kafka."""
        if not self.is_initialized or not self.producer:
            logger.error("Producer not initialized")
            return False
        
        try:
            # Add timestamp if not present
            if 'timestamp' not in interaction_data:
                interaction_data['timestamp'] = datetime.now().isoformat()
            
            # Add metadata
            interaction_data['producer'] = 'interaction-producer'
            interaction_data['version'] = '1.0'
            
            # Send message
            key = interaction_data.get('user_id')
            future = self.producer.send(
                topic=self.topic,
                key=key,
                value=interaction_data
            )
            
            # Block until message is sent or timeout
            record_metadata = future.get(timeout=10)
            
            logger.info(f"Sent interaction to topic {record_metadata.topic}, "
                       f"partition {record_metadata.partition}, offset {record_metadata.offset}")
            
            return True
            
        except KafkaError as e:
            logger.error(f"Kafka error sending interaction: {e}")
            return False
        except Exception as e:
            logger.error(f"Error sending interaction: {e}")
            return False
    
    def send_batch_interactions(self, interactions: List[Dict[str, Any]]) -> int:
        """Send multiple interactions in a batch."""
        if not self.is_initialized or not self.producer:
            logger.error("Producer not initialized")
            return 0
        
        success_count = 0
        
        try:
            for interaction in interactions:
                if self.send_interaction(interaction):
                    success_count += 1
            
            # Flush to ensure all messages are sent
            self.producer.flush()
            
            logger.info(f"Sent {success_count}/{len(interactions)} interactions successfully")
            return success_count
            
        except Exception as e:
            logger.error(f"Error sending batch interactions: {e}")
            return success_count
    
    def close(self) -> None:
        """Close the producer."""
        if self.producer:
            try:
                self.producer.flush()
                self.producer.close()
                logger.info("Kafka producer closed")
            except Exception as e:
                logger.error(f"Error closing producer: {e}")
            finally:
                self.producer = None
                self.is_initialized = False


class FeedbackProducer:
    """Kafka producer for recommendation feedback."""
    
    def __init__(self, bootstrap_servers: List[str] = ['localhost:9092'],
                 topic: str = 'recommendation-feedback'):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.producer: Optional[KafkaProducer] = None
        self.is_initialized = False
    
    def initialize(self) -> None:
        """Initialize Kafka producer for feedback."""
        if self.is_initialized:
            logger.warning("Feedback producer already initialized")
            return
        
        try:
            logger.info("Initializing Kafka feedback producer...")
            
            # Create producer configuration
            producer_config = {
                'bootstrap_servers': self.bootstrap_servers,
                'value_serializer': lambda x: json.dumps(x, default=str).encode('utf-8'),
                'key_serializer': lambda x: x.encode('utf-8') if x else None,
                'acks': 'all',
                'retries': 3,
                'retry_backoff_ms': 100,
                'batch_size': 16384,
                'linger_ms': 5,
                'buffer_memory': 33554432,
                'compression_type': 'snappy',
                'max_request_size': 1048576,
                'security_protocol': 'PLAINTEXT',
                'api_version': (0, 11, 5)
            }
            
            self.producer = KafkaProducer(**producer_config)
            self.producer.bootstrap_connected()
            
            self.is_initialized = True
            logger.info("Kafka feedback producer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka feedback producer: {e}")
            raise
    
    def send_feedback(self, feedback_data: Dict[str, Any]) -> bool:
        """Send recommendation feedback to Kafka."""
        if not self.is_initialized or not self.producer:
            logger.error("Feedback producer not initialized")
            return False
        
        try:
            # Add timestamp if not present
            if 'timestamp' not in feedback_data:
                feedback_data['timestamp'] = datetime.now().isoformat()
            
            # Add metadata
            feedback_data['producer'] = 'feedback-producer'
            feedback_data['version'] = '1.0'
            
            # Send message
            key = feedback_data.get('user_id')
            future = self.producer.send(
                topic=self.topic,
                key=key,
                value=feedback_data
            )
            
            # Block until message is sent
            record_metadata = future.get(timeout=10)
            
            logger.info(f"Sent feedback to topic {record_metadata.topic}, "
                       f"partition {record_metadata.partition}, offset {record_metadata.offset}")
            
            return True
            
        except KafkaError as e:
            logger.error(f"Kafka error sending feedback: {e}")
            return False
        except Exception as e:
            logger.error(f"Error sending feedback: {e}")
            return False
    
    def close(self) -> None:
        """Close the feedback producer."""
        if self.producer:
            try:
                self.producer.flush()
                self.producer.close()
                logger.info("Kafka feedback producer closed")
            except Exception as e:
                logger.error(f"Error closing feedback producer: {e}")
            finally:
                self.producer = None
                self.is_initialized = False


class StreamingDataProducer:
    """Combined producer for all streaming data."""
    
    def __init__(self, bootstrap_servers: List[str] = ['localhost:9092']):
        self.bootstrap_servers = bootstrap_servers
        self.interaction_producer = InteractionProducer(bootstrap_servers)
        self.feedback_producer = FeedbackProducer(bootstrap_servers)
        self.is_initialized = False
    
    def initialize(self) -> None:
        """Initialize all producers."""
        try:
            self.interaction_producer.initialize()
            self.feedback_producer.initialize()
            self.is_initialized = True
            logger.info("All streaming producers initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize streaming producers: {e}")
            raise
    
    def send_user_interaction(self, user_id: str, product_id: str, interaction_type: str,
                            rating: Optional[float] = None, session_id: Optional[str] = None,
                            device_type: Optional[str] = None, **kwargs) -> bool:
        """Send a user interaction."""
        interaction_data = {
            'user_id': user_id,
            'product_id': product_id,
            'interaction_type': interaction_type,
            'rating': rating,
            'session_id': session_id,
            'device_type': device_type,
            **kwargs
        }
        
        return self.interaction_producer.send_interaction(interaction_data)
    
    def send_recommendation_feedback(self, user_id: str, product_id: str, 
                                   recommendation_id: str, feedback_type: str,
                                   rating: Optional[float] = None, **kwargs) -> bool:
        """Send recommendation feedback."""
        feedback_data = {
            'user_id': user_id,
            'product_id': product_id,
            'recommendation_id': recommendation_id,
            'feedback_type': feedback_type,
            'rating': rating,
            **kwargs
        }
        
        return self.feedback_producer.send_feedback(feedback_data)
    
    def close(self) -> None:
        """Close all producers."""
        self.interaction_producer.close()
        self.feedback_producer.close()
        self.is_initialized = False


# Example usage and testing
if __name__ == "__main__":
    # Initialize producer
    producer = StreamingDataProducer(['localhost:9092'])
    
    try:
        producer.initialize()
        
        # Send sample interactions
        sample_interactions = [
            {
                'user_id': 'user_123',
                'product_id': 'product_456',
                'interaction_type': 'view',
                'device_type': 'mobile'
            },
            {
                'user_id': 'user_123',
                'product_id': 'product_789',
                'interaction_type': 'purchase',
                'rating': 5.0,
                'device_type': 'desktop'
            }
        ]
        
        # Send interactions
        for interaction in sample_interactions:
            success = producer.send_user_interaction(**interaction)
            print(f"Interaction sent: {success}")
        
        # Send sample feedback
        feedback_success = producer.send_recommendation_feedback(
            user_id='user_123',
            product_id='product_456',
            recommendation_id='rec_001',
            feedback_type='click'
        )
        print(f"Feedback sent: {feedback_success}")
        
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.close()
