"""
Webex data extractor module.
"""
import logging
from typing import List, Dict, Any
from prefect.cache_policies import NO_CACHE
from webexpythonsdk import WebexAPI
from prefect import task, get_run_logger

class WebexExtractor:
    """Handles extraction of data from Webex APIs."""

    def __init__(self, access_token: str, user_id: str, db=None):
        """
        Initialize the Webex extractor.
        
        Args:
            access_token: Webex API access token
            user_id: Webex user ID
            db: Database connection (unused in rollback version)
        """
        self.access_token = access_token
        self.user_id = user_id
        self.api = WebexAPI(access_token=access_token)

    @task(name="extract_rooms", retries=3, retry_delay_seconds=30, cache_policy=NO_CACHE)
    def extract_rooms(self) -> List[Dict[str, Any]]:
        """
        Extract all Webex rooms that the user is part of.
        
        Returns:
            List of room dictionaries
        """
        logger = get_run_logger()
        try:
            logger.info("Starting room extraction")
            rooms = list(self.api.rooms.list())

            room_data = []
            for room in rooms:
                room_dict = {
                    'id': room.id,
                    'title': room.title,
                    'type': room.type,
                    'created': room.created,
                    'lastActivity': room.lastActivity
                }
                room_data.append(room_dict)

            logger.info(f"Successfully extracted {len(room_data)} rooms")
            return room_data

        except Exception as e:
            logger.error(f"Error extracting rooms: {str(e)}")
            raise
    
    @task(name="extract_messages", retries=3, retry_delay_seconds=30, cache_policy=NO_CACHE)
    def extract_messages(self, room_id: str, room_title: str) -> List[Dict[str, Any]]:
        """
        Extract all messages from a specific room.
        
        Args:
            room_id: Room ID to extract messages from
            room_title: Room title for logging

        Returns:
            List of message dictionaries
        """
        logger = get_run_logger()
        try:
            logger.info(f"Starting message extraction for room: {room_title}")
            messages = list(self.api.messages.list(roomId=room_id, max=20))

            message_data = []
            for message in messages:
                if message.personEmail == 'sksathish379@gmail.com': # bot's email
                    continue
                message_dict = {
                    'id': message.id,
                    'roomId': message.roomId,
                    'personId': message.personId,
                    'personEmail': message.personEmail,
                    'text': message.text,
                    'mentionedPeople': message.mentionedPeople,
                    'created': str(message.created),
                    'updated': message.updated if hasattr(message, 'updated') else None
                }
                message_data.append(message_dict)

            logger.info(f"Successfully extracted {len(message_data)} messages from room {room_title}")
            return message_data

        except Exception as e:
            logger.error(f"Error extracting messages from room {room_title}: {str(e)}")
            raise
    
    @task(name="extract_all_messages", retries=3, retry_delay_seconds=30, cache_policy=NO_CACHE)
    def extract_all_messages(self) -> List[Dict[str, Any]]:
        """
        Extract all messages from all rooms.

        Returns:
            List of all message dictionaries
        """
        logger = get_run_logger()
        try:
            logger.info("Starting extraction of all messages")

            # Get all rooms
            rooms = self.extract_rooms()

            all_messages = []
            for room in rooms:
                # Skip direct message rooms
                if room['type'] == 'direct':
                    continue

                room_messages = self.extract_messages(room['id'], room['title'])
                all_messages.extend(room_messages)

            logger.info(f"Successfully extracted {len(all_messages)} total messages")
            return all_messages
            
        except Exception as e:
            logger.error(f"Error extracting all messages: {str(e)}")
            raise
