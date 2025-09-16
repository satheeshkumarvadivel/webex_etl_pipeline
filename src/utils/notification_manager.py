"""
Notification manager for sending action items to users via Webex.
"""
from typing import List, Dict, Any
from collections import defaultdict
from prefect import task, get_run_logger
from prefect.cache_policies import NO_CACHE
from webexpythonsdk import WebexAPI


class NotificationManager:
    """Handles sending action item notifications to users via Webex."""

    def __init__(self, webex_access_token: str, db):
        """
        Initialize the notification manager.

        Args:
            webex_access_token: Webex API access token
            db: Database connection instance
        """
        self.webex_api = WebexAPI(access_token=webex_access_token)
        self.db = db

    @task(name="send_action_items_to_users", retries=1, retry_delay_seconds=10, cache_policy=NO_CACHE)
    def send_action_items_to_users(self) -> Dict[str, Any]:
        """
        Send action items to assigned users via Webex messages.

        Returns:
            Dictionary with send results
        """
        logger = get_run_logger()
        try:
            logger.info("Starting to send action items to users")

            # Get action items from database
            action_items = self._get_action_items_from_db()

            if not action_items:
                logger.info("No action items found to send")
                return {'status': 'success', 'messages_sent': 0}

            # Group action items by action_item_to
            grouped_items = self._group_action_items_by_assignee(action_items)

            messages_sent = 0
            for person_id, items in grouped_items.items():
                if person_id:  # Only send if person_id exists
                    try:
                        # Format and send message
                        message = self._format_action_items_message(items)
                        self._send_webex_message(person_id, message)
                        messages_sent += 1
                        logger.info(f"Sent action items to user: {person_id}")
                    except Exception as e:
                        logger.error(f"Failed to send message to {person_id}: {str(e)}")

            logger.info(f"Successfully sent action items to {messages_sent} users")
            return {
                'status': 'success',
                'messages_sent': messages_sent,
                'total_action_items': len(action_items)
            }

        except Exception as e:
            logger.error(f"Error sending action items to users: {str(e)}")
            raise

    def _get_action_items_from_db(self) -> List[Dict[str, Any]]:
        """Get action items from database."""
        try:
            # Get action items that are still open and have an assignee
            action_items = self.db.select(
                table='action_item',
                where={'status': 'OPEN'}
            )

            # Filter out items without assignee
            return [item for item in action_items if item.get('action_item_to')]

        except Exception as e:
            raise Exception(f"Error fetching action items from database: {str(e)}")

    def _group_action_items_by_assignee(self, action_items: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
        """Group action items by assignee (action_item_to)."""
        grouped = defaultdict(list)

        for item in action_items:
            assignee = item.get('action_item_to')
            if assignee:
                grouped[assignee].append(item)

        return dict(grouped)

    def _format_action_items_message(self, action_items: List[Dict[str, Any]]) -> str:
        """
        Format action items as a markdown message.

        Args:
            action_items: List of action items for a user

        Returns:
            Formatted markdown message
        """
        # Sort by priority (high to low)
        priority_order = {'high': 0, 'medium': 1, 'low': 2}
        sorted_items = sorted(
            action_items,
            key=lambda x: priority_order.get(x.get('priority', 'low'), 2)
        )

        message_lines = [
            "",
            "## 📋 Your Action Items",
            "",
            "Good Morning! Here are the things that you need to take care of:",
            ""
        ]

        for item in sorted_items:
            priority = item.get('priority', 'low').upper()
            priority_emoji = "🔴" if priority == "HIGH" else "🟢"

            original_message = item.get('original_message', 'No description')
            due_date = item.get('action_item_due_date')

            # Format the bullet point
            bullet_line = f"• **{priority_emoji} {priority}**: {original_message}"

            if due_date and due_date != 'None':
                bullet_line += f" *(Due: {due_date})*"

            message_lines.append(bullet_line)
            message_lines.append("")  # Add empty line for spacing

        message_lines.extend([
            "---",
            "",
            "*Have a Great Day!* 🚀",
        ])

        return "\n".join(message_lines)

    def _send_webex_message(self, person_id: str, message: str) -> None:
        """
        Send a direct message to a Webex user.

        Args:
            person_id: Webex person ID
            message: Message content in markdown format
        """
        try:
            self.webex_api.messages.create(
                toPersonId=person_id,
                markdown=message
            )
        except Exception as e:
            raise Exception(f"Failed to send Webex message to {person_id}: {str(e)}")
