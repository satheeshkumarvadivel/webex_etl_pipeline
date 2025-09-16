"""
Configuration settings for the Webex ETL pipeline.
"""
import os
from dotenv import load_dotenv
from typing import Optional

# Load environment variables from .env file
load_dotenv()

class Settings:
    """Configuration settings for the ETL pipeline."""
    
    def __init__(self):
        self.webex_user_id: Optional[str] = os.getenv("WEBEX_USER_ID")
        self.webex_access_token: Optional[str] = os.getenv("WEBEX_ACCESS_TOKEN")
        self.llm_model: str = os.getenv("LLM_MODEL")
        self.google_api_key: str = os.getenv("GOOGLE_API_KEY")
        self.post_action_item: bool = os.getenv("POST_ACTION_ITEM", "False").lower() == "true"
        self.action_items_output_path: str = "data/action_items"
        self.logs_path: str = "logs"

        # PostgreSQL Database Configuration
        self.postgres_db: str = os.getenv("POSTGRES_DB", "webex_agent")
        self.postgres_user: str = os.getenv("POSTGRES_USER", "postgres")
        self.postgres_password: str = os.getenv("POSTGRES_PASSWORD", "terminus")
        self.postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
        self.postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))

    def validate(self) -> None:
        """Validate required configuration settings."""
        if not self.webex_user_id:
            raise ValueError("WEBEX_USER_ID environment variable is required")
        if not self.webex_access_token:
            raise ValueError("WEBEX_ACCESS_TOKEN environment variable is required")
        if not self.google_api_key:
            raise ValueError("GOOGLE_API_KEY environment variable is required")
        if not self.postgres_db:
            raise ValueError("POSTGRES_DB environment variable is required")
        if not self.postgres_user:
            raise ValueError("POSTGRES_USER environment variable is required")
        if not self.postgres_password:
            raise ValueError("POSTGRES_PASSWORD environment variable is required")

# Global settings instance
settings = Settings()
