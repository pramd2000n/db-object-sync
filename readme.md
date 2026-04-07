# DB Object Sync Tool

A Python-based ETL tool to sync database objects between MySQL and MSSQL.

## Features

- MySQL → MSSQL sync
- Chunk-based processing
- Resume support
- Retry mechanism
- Config-driven table sync
- Logging support

## Project Structure

```
config/
src/
logs/
```

## Setup

```bash
pip install -r requirements.txt
```

Create `.env` file for database credentials.

## Run

```bash
python src/main.py
```
