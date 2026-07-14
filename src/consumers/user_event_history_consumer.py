"""
Kafka Historical User Event Consumer (Event Sourcing)
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""

import json
import os
from logger import Logger
from typing import Optional
from kafka import KafkaConsumer
from handlers.handler_registry import HandlerRegistry


class UserEventHistoryConsumer:
    """A consumer that starts reading Kafka events from the earliest point from a given topic"""
    
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        registry: HandlerRegistry,
        output_dir: str = "output",
        output_filename: str = "user_events_history.json",
        consumer_timeout_ms: int = 5000,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.registry = registry
        self.auto_offset_reset = "earliest"
        self.consumer_timeout_ms = consumer_timeout_ms
        self.output_dir = output_dir
        self.output_path = os.path.join(output_dir, output_filename)
        self.consumer: Optional[KafkaConsumer] = None
        self.logger = Logger.get_instance("UserEventHistoryConsumer")
    
    def start(self) -> None:
        """Start consuming messages from Kafka"""
        self.logger.info(f"Démarrer un consommateur : {self.group_id}")
        
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset=self.auto_offset_reset,
                consumer_timeout_ms=self.consumer_timeout_ms,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                enable_auto_commit=True,
            )

            events = []
            for message in self.consumer:
                event_data = message.value
                events.append(event_data)
                self.logger.debug(
                    f"Historique — offset={message.offset} event={event_data.get('event')}"
                )

            os.makedirs(self.output_dir, exist_ok=True)
            with open(self.output_path, 'w', encoding='utf-8') as f:
                f.write(json.dumps(events, indent=2, ensure_ascii=False))

            self.logger.info(
                f"Historique terminé : {len(events)} événement(s) enregistré(s) dans {self.output_path}"
            )
        except Exception as e:
            self.logger.error(f"Erreur: {e}", exc_info=True)
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop the consumer gracefully"""
        if self.consumer:
            self.consumer.close()
            self.logger.info("Arrêter le consommateur!")
            self.consumer = None
