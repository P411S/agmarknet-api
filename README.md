# Agmarknet – Agricultural Market Data & Price Prediction API

An agricultural market data processing and price prediction system designed to collect, clean, process, and forecast commodity prices across Indian states using Python and Supabase.

## Overview

Agmarknet is a data pipeline and API project developed as part of **BhuMitra**, an agricultural technology platform.

The project processes agricultural commodity market-price data, generates short-term price forecasts, and makes market information available through API endpoints.

## Key Features

- **Data Extraction:** Collects agricultural market data using automated extraction scripts.
- **Data Cleaning:** Processes and standardizes commodity price records across states.
- **Price Prediction:** Generates short-term commodity price forecasts using a hybrid trend-based prediction approach.
- **Database Integration:** Uploads processed market data and predictions to Supabase.
- **REST API:** Provides endpoints to retrieve market prices and commodity forecasts.
- **Pipeline Logging:** Records pipeline execution stages, processed records, and errors.
- **Automation:** Includes a pipeline runner and Windows batch execution support.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming Language | Python |
| API Framework | FastAPI |
| Data Processing | Pandas, NumPy |
| Data Collection | Selenium |
| Database | Supabase |
| API Server | Uvicorn |
| Authentication Utilities | Passlib, Bcrypt |

## Project Structure

```text
agmarknet-api/
│
├── .github/
│   └── workflows/             # GitHub Actions workflows
│
├── Data/                      # Agricultural market datasets
├── Screenshots/               # Pipeline screenshots
├── APK_Images/                # Supporting application images
│
├── api_server.py              # FastAPI application
├── extract_data.py            # Data extraction
├── cleaned_data.py             # Data cleaning and processing
├── hybrid_predict_prices.py   # Commodity price prediction
│
├── upload_data.py              # Upload processed market data
├── upload_predictions.py       # Upload prediction records
├── upload_logs.py              # Upload pipeline logs
│
├── run_pipeline.py             # Main pipeline execution
├── run_pipeline.bat            # Windows execution script
├── states_ut.py                # State and UT information
│
├── prediction_pipeline_log.csv # Pipeline execution logs
├── requirements.txt            # Python dependencies
└── Procfile                    # Deployment configuration
```

## Data Pipeline

The project follows a multi-stage processing workflow:

```text
Agricultural Market Data
          |
          v
    Data Extraction
          |
          v
     Data Cleaning
          |
          v
  Processed Market Data
          |
          +------------------+
          |                  |
          v                  v
   Supabase Upload     Price Prediction
                             |
                             v
                    Prediction Upload
                             |
                             v
                      Supabase Database
                             |
                             v
                         FastAPI
                             |
                             v
                     API Consumers
```

## API Endpoints

The FastAPI application currently provides the following endpoints:

| Method | Endpoint | Description |
|---|---|---|
| GET | `/` | API health check |
| POST | `/signup` | Register a user |
| POST | `/login` | Authenticate a user |
| GET | `/profile/{user_id}` | Retrieve user profile |
| GET | `/market-prices` | Retrieve recent market prices |
| GET | `/commodity-forecast` | Retrieve a commodity's price forecast |

### Commodity Forecast

The forecast endpoint accepts two query parameters:

- `commodity` – Commodity name.
- `state` – State name.

Example:

```http
GET /commodity-forecast?commodity=Onion&state=Gujarat
```

The response includes the latest available price and forecast records.

## Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/P411S/agmarknet-api.git
cd agmarknet-api
```

### 2. Create a virtual environment

```bash
python -m venv venv
```

Activate it:

**Windows:**
```bash
venv\Scripts\activate
```

**macOS/Linux:**
```bash
source venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure the database

Configure your Supabase project and create the required database tables:

- `users`
- `agmarknet_prices`
- `agmarknet_price_predictions`

Use environment variables for database credentials. Never commit service-role keys, passwords, or other secrets to GitHub.

**Note:** The current scripts also contain machine-specific file paths and require configuration before they can run on another computer. The credential handling should be refactored to environment variables before using this repository as a runnable public setup.

### 5. Run the API

```bash
uvicorn api_server:app --reload
```

Open the interactive API documentation at:

```text
http://127.0.0.1:8000/docs
```

## Future Improvements

- Move all credentials and configuration into environment variables.
- Make pipeline paths configurable across operating systems.
- Improve prediction model evaluation and validation.
- Add automated tests for API endpoints and data processing.
- Improve API authentication and error handling.

## Project Context

This repository contains the agricultural market data processing, prediction, database integration, and API components of the **BhuMitra – Smart Agriculture Platform**.

---

**Repository:** [P411S/agmarknet-api](https://github.com/P411S/agmarknet-api)
