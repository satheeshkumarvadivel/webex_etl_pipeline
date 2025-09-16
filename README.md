# Webex ETL Pipeline

An ETL pipeline that extracts chat data from Webex APIs, transforms it to identify action items, and schedules execution using Prefect.

## Features

- Extract messages from all Webex rooms
- Identify action items using keyword matching
- Transform data into LLM-readable format
- Schedule execution every 5 minutes
- Comprehensive logging and error handling
- Modular, maintainable code structure

## Setup

### Local Development Setup
1. Create and Activate venv
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

2. Install dependencies
```bash
pip install -r requirements.txt
```

3. Set up environment variables
```bash
cp .env.example .env
# Edit .env file with your actual API keys and tokens
```

### Docker Setup

1. **Prerequisites**
   - Docker and Docker Compose installed
   - PostgreSQL running locally on port 50074
   - Environment variables configured

2. **Environment Configuration**
   ```bash
   cp .env.example .env
   # Edit .env file with your actual values:
   # - WEBEX_USER_ID
   # - WEBEX_ACCESS_TOKEN
   # - LLM_MODEL
   # - GOOGLE_API_KEY
   ```

3. **Build and Run with Docker Compose**
   ```bash
   # Build and start the application
   docker-compose up --build
   
   # Run in detached mode
   docker-compose up -d --build
   
   # View logs
   docker-compose logs -f webex-etl
   
   # Stop the application
   docker-compose down
   ```

4. **Manual Docker Commands**
   ```bash
   # Build the image
   docker build -t webex-etl-pipeline .
   
   # Run the container
   docker run --network host \
     --env-file .env \
     -v $(pwd)/data:/app/data \
     -v $(pwd)/logs:/app/logs \
     webex-etl-pipeline
   ```

## Run Application

### With Docker (Recommended)
```bash
docker-compose up --build
```

### Local Development
```bash
# Start Prefect server
prefect server start --host 0.0.0.0 --port 4200
export PREFECT_API_URL="http://0.0.0.0:4200/api"

# Run the pipeline
python3 src/main.py
```

## Project Structure
```
webex_etl_pipeline/
├── src/
│   ├── main.py                 # Main ETL pipeline
│   ├── config/
│   │   └── settings.py         # Configuration management
│   ├── extractors/
│   │   └── webex_extractor.py  # Webex API integration
│   ├── transformers/
│   │   └── message_transformer.py # Message processing
│   └── utils/
│       ├── logging_config.py   # Logging setup
│       └── postgres_db.py      # Database utilities
├── data/
│   └── action_items/           # Output directory
├── logs/                       # Application logs
├── Dockerfile                  # Docker image definition
├── docker-compose.yml          # Docker Compose configuration
└── requirements.txt            # Python dependencies
```

## Database Configuration
The application connects to a local PostgreSQL database:
- **Host**: localhost
- **Port**: 50074
- **Database**: webex_agent
- **User**: <username>
- **Password**: <password>

Make sure your PostgreSQL instance is running and accessible before starting the application.
