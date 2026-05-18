# Weather ETL Pipeline — Airflow on AWS

An automated hourly ETL pipeline that extracts live weather data from the OpenWeatherMap API, transforms it, and loads it as a Parquet file to AWS S3. Orchestrated with Apache Airflow running on AWS EC2.

---

## Architecture

```
OpenWeatherMap API --> Apache Airflow (EC2) --> AWS S3
```

**Pipeline flow:**
```
is_weather_api_available >> extract_weather_data >> transform_load_weather_data
```

---

## Tech Stack

| Tool | Purpose |
|---|---|
| Apache Airflow 3 | Pipeline orchestration and scheduling |
| AWS EC2 | Hosts Airflow in the cloud |
| AWS S3 | Stores output Parquet files |
| AWS IAM Role | Secure EC2-to-S3 authentication (no hardcoded credentials) |
| OpenWeatherMap API | Source of live weather data |
| Python / Pandas | Data transformation |
| Parquet / PyArrow | Output file format |

---

## Project Structure

```
weather/
├── dags/
│   └── weather_dag.py        # Airflow DAG definition
├── weather.py                # Local test script (requests library)
├── setup.sh                  # EC2 setup script
├── requirements.txt          # Python dependencies
├── docker-compose.yaml       # Local Airflow via Docker
└── .env                      # Environment variables (not committed)
```

---

## DAG Overview

The DAG runs hourly and contains 3 tasks:

| Task | Operator | Description |
|---|---|---|
| `is_weather_api_available` | HttpSensor | Polls the API until it responds |
| `extract_weather_data` | HttpOperator | Fetches weather JSON, stores in XCom |
| `transform_load_weather_data` | PythonOperator | Transforms data, writes Parquet to S3 |

### Output schema

| Column | Description |
|---|---|
| City | City name |
| Description | Weather description |
| Temperature (F) | Temperature in Fahrenheit |
| Pressure | Atmospheric pressure |
| Humidity | Humidity percentage |
| Wind Speed | Wind speed |
| Time of Record | Local time of the reading |

---

## Prerequisites

- AWS account with S3 bucket created
- OpenWeatherMap API key (free tier)
- Docker Desktop (for local setup)
- Python 3.8+

---

## Local Setup (Docker)

```bash
# Clone the repo
git clone <your-repo-url>
cd weather

# Create .env file
cp .env.example .env
# Fill in FERNET_KEY, AWS credentials, API key

# Start Airflow
docker-compose up -d
```

Open `http://localhost:8080` — login: `airflow / airflow`

### Add Airflow connections

In the UI go to **Admin → Connections** and add:

**weather_map_api**
- Conn Type: `HTTP`
- Host: `https://api.openweathermap.org`

**aws_default**
- Conn Type: `Amazon Web Services`
- AWS Access Key ID: your key
- AWS Secret Access Key: your secret

---

## EC2 Deployment

### 1. Launch EC2 instance
- OS: Ubuntu 22.04+
- Instance type: `t3.medium` or larger
- Security group: open ports `22` (SSH) and `8080` (Airflow UI)
- Attach IAM role with `AmazonS3FullAccess`

### 2. SSH into the instance
```bash
ssh -i your-key.pem ubuntu@your-ec2-ip
```

### 3. Run setup script
```bash
chmod +x setup.sh
./setup.sh
```

### 4. Copy DAG file
```bash
scp -i your-key.pem dags/weather_dag.py ubuntu@your-ec2-ip:~/airflow/dags/
```

### 5. Start Airflow
```bash
source airflow_venv/bin/activate
airflow api-server -p 8080 &
airflow scheduler &
```

### 6. Access the UI
Open `http://your-ec2-ip:8080`

The password is auto-generated on first run:
```bash
cat ~/airflow/simple_auth_manager_passwords.json.generated
```

---

## IAM Role (Recommended)

Rather than using hardcoded credentials, attach an IAM role to the EC2 instance:

1. **IAM → Roles → Create role → EC2**
2. Attach `AmazonS3FullAccess`
3. **EC2 → Actions → Security → Modify IAM role**

The DAG uses `boto3` default credential discovery — it will automatically use the instance role when running on EC2.

---

## Dependencies

```
apache-airflow
apache-airflow-providers-http
pandas
s3fs
pyarrow
```

---

## Environment Variables

Create a `.env` file (never commit this):

```
FERNET_KEY=<generated with python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())">
AIRFLOW_UID=50000
AIRFLOW__CORE__LOAD_EXAMPLES=False
_PIP_ADDITIONAL_REQUIREMENTS=s3fs pyarrow
```

AWS credentials are only needed for local Docker setup. On EC2 use the IAM role instead.
