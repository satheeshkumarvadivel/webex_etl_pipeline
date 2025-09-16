"""
Prompt utility module for managing prompt templates.
"""
from pathlib import Path
from typing import Any


class PromptManager:
    """Utility class for managing prompt templates."""

    def __init__(self, prompts_dir: str = "src/prompts"):
        """
        Initialize the PromptManager.

        Args:
            prompts_dir: Directory containing prompt template files
        """
        self.prompts_dir = Path(prompts_dir)
        if not self.prompts_dir.exists():
            raise FileNotFoundError(f"Prompts directory not found: {prompts_dir}")

    def get_prompt(self, prompt_filename: str, **kwargs: Any) -> str:
        """
        Read a prompt template from file and format it with provided variables.

        Args:
            prompt_filename: Name of the prompt template file
            **kwargs: Variables to format into the prompt template

        Returns:
            Formatted prompt string

        Raises:
            FileNotFoundError: If the prompt file doesn't exist
            KeyError: If required template variables are missing
        """
        prompt_path = self.prompts_dir / prompt_filename

        if not prompt_path.exists():
            raise FileNotFoundError(f"Prompt file not found: {prompt_path}")

        try:
            with open(prompt_path, 'r', encoding='utf-8') as f:
                template = f.read()

            # Format the template with provided variables
            formatted_prompt = template.format(**kwargs)
            return formatted_prompt

        except KeyError as e:
            raise KeyError(f"Missing required template variable: {e}")
        except Exception as e:
            raise Exception(f"Error reading or formatting prompt template: {e}")
