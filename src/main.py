"""
Main ETL pipeline orchestration using Prefect.
"""
from datetime import datetime

from prefect import flow, serve, get_run_logger

from config.settings import settings
from extractors.webex_extractor import WebexExtractor
from transformers.message_transformer import MessageTransformer
from utils.postgres_db import PostgresDB
from utils.notification_manager import NotificationManager

@flow(name="webex_etl_pipeline", log_prints=False)
def webex_etl_pipeline():
    """
    Main ETL pipeline flow that extracts Webex messages,
    transforms them to identify action items, and saves them for LLM processing.
    """
    logger = get_run_logger()
    try:
        logger.info("Starting Webex ETL pipeline execution")

        # Validate settings
        settings.validate()

        # Initialize database connection
        db = PostgresDB(
            dbname=settings.postgres_db,
            user=settings.postgres_user,
            password=settings.postgres_password,
            host=settings.postgres_host,
            port=settings.postgres_port
        )

        # Initialize extractor and transformer
        extractor = WebexExtractor(
            access_token=settings.webex_access_token,
            user_id=settings.webex_user_id
        )

        transformer = MessageTransformer(
            db=db,
            output_path=settings.action_items_output_path,
            llm_model=settings.llm_model,
            google_api_key=settings.google_api_key,
            webex_access_token=settings.webex_access_token
        )

        # Extract messages from all rooms
        logger.info("\n\nPhase 1: Extracting messages from Webex")
        logger.info("===================================================================================")
        messages = extractor.extract_all_messages()
        logger.info("===================================================================================")

        # Transform messages to identify action items
        logger.info("\n\nPhase 2: Transforming messages to identify action items")
        logger.info("===================================================================================")
        action_items = transformer.transform_messages(messages)
        logger.info("===================================================================================")

        # Save action items to JSON file
        logger.info("\n\nPhase 3: Saving action items for LLM processing")
        logger.info("===================================================================================")
        output_file = transformer.save_action_items(action_items)
        logger.info("===================================================================================")

        logger.info(f"ETL pipeline completed successfully. Output file: {output_file}")
        logger.info(f"Total action items identified: {len(action_items)}")

        # Phase 4: Send action items to users (if enabled)
        notification_result = None
        # check if post_action_item is True or current time is 10am
        if settings.post_action_item or datetime.now().hour == 10:
            logger.info("\n\nPhase 4: Sending action items to users")
            logger.info("===================================================================================")
            notification_manager = NotificationManager(
                webex_access_token=settings.webex_access_token,
                db=db
            )
            notification_result = notification_manager.send_action_items_to_users()
            logger.info("===================================================================================")
        else:
            logger.info("Phase 4: Skipping action item notifications (POST_ACTION_ITEM=False)")

        result = {
            'status': 'success',
            'total_messages': len(messages),
            'action_items_count': len(action_items),
            'output_file': output_file
        }

        if notification_result:
            result['notification_result'] = notification_result

        return result

    except Exception as e:
        logger.error(f"ETL pipeline failed: {str(e)}")
        raise

if __name__ == "__main__":
    webex_etl_pipeline()
    # every 5 minutes
    # webex_etl_pipeline.serve(
    #     name="webex-etl-deployment",
    #     cron="*/5 * * * *"
    # )
