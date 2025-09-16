"""
Logging configuration for the ETL pipeline.
"""
import logging
import os
from datetime import datetime
from pathlib import Path

def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """
    Set up logging configuration for the ETL pipeline.
    
    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
    
    Returns:
        Configured logger instance
    """
    # Create logs directory if it doesn't exist
    logs_dir = Path("logs")
    logs_dir.mkdir(exist_ok=True)
    
    # Create log filename with timestamp
    log_filename = logs_dir / f"webex_etl_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
    
    # Configure logging
    logging.basicConfig(
        level=log_level.upper(),
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(log_filename)
        ]
    )

    logger = logging.getLogger(__name__)
    logger.info(f"Logging configured. Log file: {log_filename}")
    
    return logger
