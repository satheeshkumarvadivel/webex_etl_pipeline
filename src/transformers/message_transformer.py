"""
Message transformer module for identifying action items.
"""
import json
import sys
from pathlib import Path
from typing import List, Dict, Any, Optional
from datetime import datetime
from prefect import task, get_run_logger
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.messages import HumanMessage, SystemMessage
from prefect.cache_policies import NO_CACHE
from webexpythonsdk import WebexAPI

# Add src directory to Python path for imports
src_path = Path(__file__).parent.parent
sys.path.append(str(src_path))

from utils.prompt_manager import PromptManager

class MessageTransformer:
    """Handles transformation of Webex messages to identify action items."""
    
    def __init__(self, db, llm_model: str, google_api_key: str, webex_access_token: str, output_path: str = "data/action_items"):
        self.db = db
        self.model = ChatGoogleGenerativeAI(
            model=llm_model,
            google_api_key=google_api_key,
            temperature=0
        )
        self.webex_api = WebexAPI(access_token=webex_access_token)
        self.output_path = Path(output_path)
        self.output_path.mkdir(parents=True, exist_ok=True)
        self.prompt_manager = PromptManager()
        print(f"Message transformer initialized with Google Gemini model: {llm_model}")

    @task(name="transform_messages", retries=1, retry_delay_seconds=15, cache_policy=NO_CACHE)
    def transform_messages(self, messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        logger = get_run_logger()
        try:
            logger.info(f"Starting transformation of {len(messages)} messages")
            action_items = []
            
            for message in messages:
                message_text = message.get('text', '')
                if self._is_action_item(message_text):
                    # Check if the message already exists in the DB to avoid duplicates
                    existing_action_item = self.db.select(table='action_item', where={'message_id': message['id']})
                    if existing_action_item:
                        continue

                    action_item_to = None
                    mentioned_people = message.get('mentionedPeople', [])
                    if len(mentioned_people) > 0:
                        action_item_to = mentioned_people[0]

                    # Transform the message into LLM context readable format
                    action_item = {
                        'message_id': message['id'],
                        'room_id': message['roomId'],
                        'user_id': message['personId'],
                        'user_email': message['personEmail'],
                        'original_message': message_text,
                        'action_item_to': action_item_to,
                        'timestamp': message['created'],
                        'last_updated': message.get('updated', message['created']),
                        'status': 'OPEN',
                        'priority': self._determine_priority(message_text),
                        'extracted_on': datetime.now().isoformat(),
                        'metadata': {
                            'source': 'webex',
                            'roomId': message['roomId'],
                            'messageId': message['id'],
                            'extractionMethod': 'keyword_matching'
                        }
                    }
                    llm_response = self._get_action_item_details_from_llm(message_text)
                    if llm_response:
                        if "action_item_due_date" in llm_response:
                            action_item['action_item_due_date'] = str(llm_response["action_item_due_date"])
                    logger.info(f'Identified action item: {action_item}')
                    action_items.append(action_item)
                    self.save_action_item_to_db(action_item)
                    logger.info("Saved action item to DB")

            logger.info(f"Successfully transformed {len(action_items)} action items")
            logger.info("\n*******************************************************************************")
            return action_items
            
        except Exception as e:
            logger.error(f"Error transforming messages: {str(e)}")
            raise
    
    @task(name="save_action_items", retries=1, retry_delay_seconds=10, cache_policy=NO_CACHE)
    def save_action_items(self, action_items: List[Dict[str, Any]]) -> str:
        logger = get_run_logger()
        try:
            # timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"action_items.json"
            filepath = self.output_path / filename
            
            # Create the output structure optimized for LLM context
            llm_context = {
                'metadata': {
                    'extractedOn': datetime.now().isoformat(),
                    'totalActionItems': len(action_items),
                    'source': 'webex_etl_pipeline',
                    'version': '1.0'
                },
                'actionItems': action_items
            }
            
            # Save to JSON file
            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(llm_context, f, indent=2, ensure_ascii=False)
            logger.info(f"Successfully saved {len(action_items)} action items to {filepath}")

            return str(filepath)
            
        except Exception as e:
            logger.error(f"Error saving action items: {str(e)}")

    def _get_action_item_details_from_llm(self, action_item: str) -> dict:
        # Get the prompt from file using PromptManager
        prompt = self.prompt_manager.get_prompt("action_item_extraction.txt", action_item=action_item,
                                                today_date=datetime.now().strftime('%Y-%m-%d'))

        # Send the prompt to the LLM
        messages = [
            SystemMessage("You are a chat bot in a webex space that helps users manage their tasks. You can read raw sentences posted by users and identify if they contain actionable items."),
            HumanMessage(prompt),
        ]
        response = self.model.invoke(messages)
        if response.content.__contains__("```json"):
            response.content = response.content.replace("```json", "").replace("```", "").strip()
        print(f'LLM response: {response.content}')
        return self._to_dict_or_none(response.content)

    def save_action_item_to_db(self, action_item: Dict[str, Any]) -> None:
        try:
            message = self.db.select(table='action_item', where={'message_id': action_item['message_id']})
            if message:
                return
            action_item['metadata'] = json.dumps(action_item['metadata'])
            self.db.insert('action_item', action_item)
        except Exception as e:
            print(f"Error saving action item to DB: {str(e)}")

    def _is_action_item(self, message_text: str) -> bool:
        """
        Determine if a chat message is about adding an action item.

        This method uses keyword matching to identify action items.
        In a production environment, you might want to use NLP or ML models.

        Args:
            message_text: The message text to analyze

        Returns:
            True if the message contains an action item, False otherwise
        """
        if not message_text:
            return False

        # Convert to lowercase for case-insensitive matching
        text_lower = message_text.lower()

        # Action item keywords and phrases
        action_keywords = [
            'action item',
            'action items',
            'todo',
            'to do',
            'to-do',
            'complete',
            'finish',
            'task',
            'assignment',
            'follow up',
            'follow-up',
            'next steps',
            'action required',
            'need to',
            'deadline',
            'due date',
            'assign',
            'responsible',
            'owner',
            'complete by',
            'deliver',
            'implement',
            'create',
            'update',
            'review',
            'approve',
            'send',
            'schedule',
            'organize',
            'prepare'
        ]

        known_false_positives = [
            'what is on my todo',
            'what is on my to do',
            'what is on my to-do',
            'what is on my task list',
            'show me my tasks',
            'list my action items',
            'list my todos',
            'list my to-dos',
            'list my tasks',
            'General update'
        ]
        # Check for known false positives first
        for false_positive in known_false_positives:
            if false_positive in text_lower:
                return False

        # Check if any action keywords are present
        for keyword in action_keywords:
            if keyword in text_lower:
                return True
        return False

    def _determine_priority(self, message_text: str) -> str:
        if not message_text:
            return 'low'

        text_lower = message_text.lower()

        # High priority indicators
        high_priority_keywords = [
            'urgent', 'asap', 'immediately', 'critical', 'emergency',
            'deadline', 'by today', 'by tomorrow', 'high priority'
        ]

        for keyword in high_priority_keywords:
            if keyword in text_lower:
                return 'high'

        return 'low'

    def _to_dict_or_none(self, text: str):
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return None
