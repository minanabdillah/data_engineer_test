import os
import schedule
import time
import pandas as pd
import duckdb
from sqlalchemy import create_engine, engine
import logging
import glob
import json
import datetime
from typing import Optional, List, Dict, Any

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

DB_HOST = os.environ.get('DB_HOST', 'db')
DB_PORT = int(os.environ.get('DB_PORT', 3306))
DB_USER = os.environ.get('DB_USER', 'root')
DB_PASSWORD = os.environ.get('MYSQL_ROOT_PASSWORD', 'minanabd')
DB_NAME = os.environ.get('DB_NAME', 'lion_parcel_db')
WAREHOUSE_PATH = os.environ.get('WAREHOUSE_PATH', '/app/output/lion_warehouse.duckdb')
JSON_SOURCE_DIR = os.environ.get('JSON_SOURCE_DIR', '/app/json_data')


class ETLPipeline:
    """
    Manages the ETL process for both the main (MySQL -> DuckDB)
    and bonus (JSON -> DuckDB) pipelines.
    """
    def __init__(self, db_conn_str: str, wh_path: str):
        """
        Initializes the ETLPipeline by creating database connections
        and ensuring the main warehouse schema exists.
        """
        self.source_engine = self.create_source_engine(db_conn_str)
        self.warehouse_con = self.create_warehouse_connection(wh_path)
        self.ensure_main_warehouse_schema()

    def create_source_engine(self, conn_str: str) -> Optional[engine.Engine]:
        """
        Creates and returns a SQLAlchemy engine for the source database.
        Returns None if connection fails.
        """
        try:
            engine = create_engine(conn_str)
            logging.info("Successfully created MySQL engine.")
            return engine
        except Exception as e:
            logging.error(f"Failed to create MySQL engine during startup: {e}")
            return None

    def create_warehouse_connection(self, path: str) -> Optional[duckdb.DuckDBPyConnection]:
        """
        Creates and returns a connection to the DuckDB data warehouse.
        Returns None if connection fails.
        """
        try:
            con = duckdb.connect(path)
            logging.info(f"Successfully connected to Data Warehouse DuckDB at {path}.")
            return con
        except Exception as e:
            logging.error(f"Failed to connect to DuckDB: {e}")
            return None

    def ensure_main_warehouse_schema(self):
        """
        Ensures the main target table and its index exist in the warehouse.
        Creates them if they don't exist.
        """
        if not self.warehouse_con:
            logging.error("No warehouse connection to ensure main schema.")
            return
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS retail_transactions_wh (
            id VARCHAR PRIMARY KEY, customer_id VARCHAR, last_status VARCHAR,
            pos_origin VARCHAR, pos_destination VARCHAR, created_at TIMESTAMP,
            updated_at TIMESTAMP, deleted_at TIMESTAMP
        );
        """
        create_index_sql = "CREATE INDEX IF NOT EXISTS idx_wh_updated_at ON retail_transactions_wh (updated_at);"
        try:
            self.warehouse_con.execute(create_table_sql)
            self.warehouse_con.execute(create_index_sql)
            logging.info("Warehouse schema (Main) and index ensured.")
        except duckdb.Error as e:
            logging.error(f"Failed to ensure warehouse schema (Main): {e}")

    def get_last_etl_timestamp(self) -> str:
        """
        Retrieves the maximum 'updated_at' timestamp from the main warehouse table
        to determine the starting point for the next incremental load.
        Returns a default old timestamp if the table is empty or doesn't exist.
        """
        default_timestamp = '1970-01-01 00:00:00'
        if not self.warehouse_con: return default_timestamp
        try:
            self.warehouse_con.execute("DESCRIBE retail_transactions_wh")
            result = self.warehouse_con.execute("SELECT MAX(updated_at) FROM retail_transactions_wh").fetchone()
            if result and result[0] is not None:
                last_time = result[0]; logging.info(f"Last ETL time (max updated_at from WH) is: {last_time}"); return str(last_time)
            else:
                logging.info("Warehouse table (Main) is empty. Fetching all data."); return default_timestamp
        except duckdb.CatalogException:
             logging.warning("Main warehouse table not found (likely first run). Using default timestamp."); return default_timestamp
        except duckdb.Error as e:
             logging.error(f"Error fetching last timestamp from DuckDB: {e}. Using default."); return default_timestamp

    def extract_data_from_source(self, last_timestamp: str) -> pd.DataFrame:
        """
        Extracts data from the source MySQL table where 'updated_at'
        is greater than the provided 'last_timestamp'.
        Handles connection errors and attempts to recreate the engine if needed.
        Returns an empty DataFrame on failure.
        """
        if not self.source_engine:
            logging.error("No source engine available. Attempting to recreate..."); self.source_engine = self.create_source_engine(build_db_conn_str())
            if not self.source_engine: logging.error("Failed to recreate source engine. Skipping extract."); return pd.DataFrame()

        query = f"SELECT * FROM retail_transactions WHERE updated_at > '{last_timestamp}'"
        logging.info(f"Extracting data from MySQL using query: {query}")
        try:
            with self.source_engine.connect() as conn:
                df_changes = pd.read_sql(query, conn)
            if not df_changes.empty:
                logging.info(f"Successfully extracted {len(df_changes)} new/changed rows.")
            return df_changes
        except Exception as e:
            logging.error(f"Failed to extract data: {e}. Attempting to dispose connection pool.");
            if self.source_engine:
                 self.source_engine.dispose()
                 self.source_engine = None
            return pd.DataFrame()

    def load_data_to_warehouse(self, df_changes: pd.DataFrame):
        """
        Loads the extracted data (changes) into the main warehouse table
        using an UPSERT (INSERT ON CONFLICT UPDATE) strategy based on the primary key 'id'.
        """
        if not self.warehouse_con: logging.error("No warehouse connection available. Skipping load."); return

        logging.info("Loading data into Data Warehouse DuckDB (UPSERT mode)...")
        try:
            self.warehouse_con.register('changes_view', df_changes)
            upsert_query = """
            INSERT INTO retail_transactions_wh
            SELECT * FROM changes_view
            ON CONFLICT (id) DO UPDATE SET
                customer_id = excluded.customer_id,
                last_status = excluded.last_status,
                pos_origin = excluded.pos_origin,
                pos_destination = excluded.pos_destination,
                created_at = excluded.created_at,
                updated_at = excluded.updated_at,
                deleted_at = excluded.deleted_at;
            """
            self.warehouse_con.execute(upsert_query); logging.info("Successfully loaded/updated data into DuckDB (UPSERT).")
            result = self.warehouse_con.execute("SELECT COUNT(*) FROM retail_transactions_wh").fetchone()
            if result: logging.info(f"Verification: Table 'retail_transactions_wh' now contains {result[0]} rows.")
        except duckdb.Error as e: logging.error(f"Failed to load data into DuckDB: {e}")
        finally:
             try: self.warehouse_con.unregister('changes_view')
             except duckdb.Error: pass

    def run_etl_pipeline(self):
        """
        Executes one cycle of the main ETL pipeline:
        get timestamp -> extract -> load.
        Includes basic error handling for the cycle.
        """
        logging.info("--- Starting ETL Cycle [Main] ---")
        try:
            last_timestamp = self.get_last_etl_timestamp()
            changed_data = self.extract_data_from_source(last_timestamp)
            if not changed_data.empty:
                self.load_data_to_warehouse(changed_data)
            else:
                logging.warning("No new data to process (Main).")
            logging.info("--- ETL Cycle [Main] Finished ---")
        except Exception as e:
            logging.critical(f"Unexpected critical error in main pipeline cycle: {e}", exc_info=True)

    def run_bonus_pipeline(self):
        """
        Executes the bonus ETL pipeline:
        Reads JSON files -> Transforms data -> Loads into a separate warehouse table.
        Designed to run monthly (checks if it's the first day of the month).
        """
        logging.info("--- Checking Bonus ETL Schedule ---")
        today = datetime.date.today()

        if today.day != 1:
            logging.info(f"Not the first day of the month (Day {today.day}). Skipping bonus execution.")
            return

        logging.info(f"Day {today.day}. Running monthly bonus ETL execution.")
        logging.info("Starting Bonus ETL: Reading JSON files...")
        json_files = glob.glob(os.path.join(JSON_SOURCE_DIR, 'result-json-*.json'))
        if not json_files:
            logging.warning(f"No JSON files found in {JSON_SOURCE_DIR}. Skipping Bonus ETL."); return

        all_metrics: List[Dict[str, Any]] = []
        all_messages_by_id: Dict[str, set] = {}
        unique_ids: set = set()

        for file_path in json_files:
            try:
                with open(file_path, 'r') as f:
                    data = json.load(f)
                messages_in_file = data.get('Messages', [])
                for metric in data.get('MetricDataResults', []):
                    metric_id = metric.get('Id')
                    if not metric_id: continue
                    unique_ids.add(metric_id)
                    for value in metric.get('Values', []):
                        if value is not None:
                             all_metrics.append({'id': metric_id, 'value_ms': value})
                    for msg in messages_in_file:
                        desc = msg.get('Description')
                        if desc:
                            if metric_id not in all_messages_by_id:
                                all_messages_by_id[metric_id] = set()
                            all_messages_by_id[metric_id].add(desc)
            except Exception as e:
                logging.error(f"Failed to process JSON file {file_path}: {e}")

        if not unique_ids:
            logging.warning("No valid metric IDs found across all JSON files. Skipping Bonus ETL."); return

        logging.info(f"Total {len(all_metrics)} data points and {len(unique_ids)} unique IDs found from {len(json_files)} files.")
        logging.info("Performing bonus data transformation...")
        df_base_ids = pd.DataFrame(list(unique_ids), columns=['id'])

        if all_metrics:
            df_values = pd.DataFrame(all_metrics)
            df_values['value_ms'] = pd.to_numeric(df_values['value_ms'], errors='coerce')
            df_avg = df_values.groupby('id')['value_ms'].mean().reset_index()
            df_merged_avg = pd.merge(df_base_ids, df_avg, on='id', how='left')
        else:
             df_merged_avg = df_base_ids
             df_merged_avg['value_ms'] = pd.NA

        df_merged_avg['load_time'] = df_merged_avg['value_ms'] / 1000 / 60

        msg_data = [{'id': metric_id, 'Message': '; '.join(sorted(list(msg_set)))}
                    for metric_id, msg_set in all_messages_by_id.items()]

        if msg_data:
            df_msg = pd.DataFrame(msg_data)
            df_final = pd.merge(df_merged_avg, df_msg, on='id', how='left')
        else:
            df_final = df_merged_avg
            df_final['Message'] = None

        df_final['runtime_date'] = datetime.date.today()
        final_columns = ['id', 'runtime_date', 'load_time', 'Message']
        df_final = df_final[final_columns]
        df_final['Message'] = df_final['Message'].fillna('')

        logging.info("Bonus transformation complete. Data ready for loading.")
        logging.info(f"Transformed Result:\n{df_final.to_string(na_rep='NULL')}")

        if not self.warehouse_con:
            logging.error("Warehouse connection unavailable. Skipping Bonus Load."); return

        table_name = 'json_metrics_wh'
        logging.info(f"Loading data into table {table_name} (replace mode)...")
        try:
            self.warehouse_con.register('bonus_metrics_view', df_final)
            self.warehouse_con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM bonus_metrics_view")
            logging.info(f"Successfully loaded bonus data into {table_name}.")
            result = self.warehouse_con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()
            if result: logging.info(f"Verification: Table '{table_name}' now contains {result[0]} rows.")
        except Exception as e:
            logging.error(f"Failed to load bonus data into DuckDB: {e}")
        finally:
             try: self.warehouse_con.unregister('bonus_metrics_view')
             except duckdb.Error: pass

def build_db_conn_str() -> str:
    """Builds the database connection string from environment variables."""
    return f"mysql+mysqlconnector://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

if __name__ == "__main__":
    logging.info("Starting ETL service...")
    db_connection_string = build_db_conn_str()
    pipeline = ETLPipeline(db_conn_str=db_connection_string, wh_path=WAREHOUSE_PATH)

    if not pipeline.source_engine or not pipeline.warehouse_con:
         logging.critical("Essential database connections failed on startup. Exiting.")
         exit(1)

    logging.info("Setting up ETL schedules...")
    schedule.every().hour.do(pipeline.run_etl_pipeline)
    schedule.every().day.at("00:00").do(pipeline.run_bonus_pipeline)

    logging.info(f"Main pipeline scheduled: {schedule.jobs[0]}")
    logging.info(f"Bonus pipeline scheduled: {schedule.jobs[1]}")

    try:
        logging.info("Performing initial run of main pipeline...")
        pipeline.run_etl_pipeline()
        logging.info("Performing initial check/run of bonus pipeline...")
        pipeline.run_bonus_pipeline()
    except Exception as e:
        logging.error(f"Failed during initial ETL run on startup: {e}", exc_info=True)

    logging.info("Scheduler started. Waiting for next scheduled job...")
    while True:
        try:
            schedule.run_pending()
            time.sleep(1)
        except KeyboardInterrupt:
             logging.info("Shutdown signal received. Exiting scheduler loop.")
             break
        except Exception as e:
             logging.error(f"Error in scheduler loop: {e}", exc_info=True)
             time.sleep(5)

    logging.info("ETL service stopped.")