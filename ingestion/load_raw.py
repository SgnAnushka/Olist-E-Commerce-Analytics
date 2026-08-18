import os
import sys
import logging
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine, text

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# Connection parameters from environment variables with standard defaults
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "3306")
DB_USER = os.getenv("DB_USER", "root")
DB_PASSWORD = os.getenv("DB_PASSWORD", "root")
DB_NAME = "olist_raw"

# CSV directory path (assumes script is run from project root or ingestion dir)
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, ".."))
DATA_DIR = os.getenv("DATA_DIR", os.path.join(PROJECT_ROOT, "data"))

# Mapping of CSV files to target table names in olist_raw schema
FILE_TABLE_MAPPING = {
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_customers_dataset.csv": "customers",
    "olist_sellers_dataset.csv": "sellers",
    "olist_products_dataset.csv": "products",
    "olist_product_category_name_translation.csv": "product_category_name_translation",
    "olist_geolocation_dataset.csv": "geolocation",
}


def get_db_engine():
    """Build and return SQLAlchemy engine for MySQL using mysql-connector-python."""
    connection_uri = f"mysql+mysqlconnector://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    return create_engine(connection_uri, pool_pre_ping=True)


def ensure_database_exists():
    """Ensure the target olist_raw database exists before loading."""
    server_uri = f"mysql+mysqlconnector://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}"
    engine = create_engine(server_uri, pool_pre_ping=True)
    with engine.connect() as conn:
        conn.execute(text(f"CREATE DATABASE IF NOT EXISTS {DB_NAME};"))
        conn.commit()
    logger.info(f"Database '{DB_NAME}' verified/created.")


def load_raw_tables():
    """Load all 9 Olist CSV files into olist_raw schema."""
    ensure_database_exists()
    engine = get_db_engine()
    
    logger.info("Starting ingestion of raw CSV datasets into MySQL...")
    logger.info(f"Source data directory: {DATA_DIR}")

    success_count = 0
    failure_count = 0

    for file_name, table_name in FILE_TABLE_MAPPING.items():
        file_path = os.path.join(DATA_DIR, file_name)
        
        # Check alternative filename for product category translation
        if not os.path.exists(file_path):
            if file_name == "olist_product_category_name_translation.csv":
                alt_path = os.path.join(DATA_DIR, "product_category_name_translation.csv")
                if os.path.exists(alt_path):
                    file_path = alt_path
                    file_name = "product_category_name_translation.csv"

        logger.info(f"--- Processing: {file_name} -> {DB_NAME}.{table_name} ---")

        if not os.path.exists(file_path):
            logger.warning(f"File not found at {file_path}. Skipping...")
            failure_count += 1
            continue

        try:
            # Read CSV file
            df = pd.read_csv(file_path)
            raw_row_count = len(df)
            logger.info(f"Read {raw_row_count:,} rows from CSV file: {file_name}")

            # Add ingestion timestamp
            df["_loaded_at"] = datetime.now()

            # Truncate and reload pattern (if_exists='replace')
            df.to_sql(
                name=table_name,
                con=engine,
                schema=DB_NAME,
                if_exists="replace",
                index=False,
                chunksize=10000,
                method="multi"
            )

            # Verify row count in database
            with engine.connect() as conn:
                result = conn.execute(text(f"SELECT COUNT(*) FROM {DB_NAME}.{table_name}"))
                db_row_count = result.scalar()

            logger.info(f"Successfully loaded {db_row_count:,} rows into {DB_NAME}.{table_name}")
            success_count += 1

        except Exception as e:
            logger.error(f"Failed to load table '{table_name}' from '{file_name}': {str(e)}", exc_info=True)
            failure_count += 1

    logger.info("==========================================")
    logger.info(f"Ingestion finished. Success: {success_count}/{len(FILE_TABLE_MAPPING)}, Failures: {failure_count}")
    logger.info("==========================================")


if __name__ == "__main__":
    load_raw_tables()
