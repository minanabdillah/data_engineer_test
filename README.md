# **Lion Parcel DE Assessment \- ETL Pipeline**

## **Project Overview**

This project implements two ETL (Extract, Transform, Load) data pipelines using Python, MySQL, DuckDB, and Docker, according to the Lion Parcel Data Engineer assessment questions.

1. **Main Pipeline (MySQL to DuckDB):**  
   * Extracts retail transaction data from a MySQL database incrementally (only fetches changed/new data).  
   * Handles soft deletes by updating data in the data warehouse.  
   * Loads data into the retail\_transactions\_wh table in the DuckDB data warehouse (output/lion_warehouse.duckdb).  
   * Runs every hour.  
2. **Bonus Pipeline (JSON to DuckDB):**  
   * Reads and consolidates data from multiple JSON files in the json\_data/ folder.  
   * Performs transformations to calculate the average load\_time (in minutes) and aggregates messages.  
   * Loads the results into the json\_metrics\_wh table in the DuckDB data warehouse (output/lion\_warehouse.duckdb), overwriting previous data.  
   * Runs **every day at 00:00 AM**, but will only process data if it is the **first day of each month**.

## **Prerequisites**

* **Docker Desktop:** Ensure Docker Desktop is installed and running on your computer. Download from the [official Docker website](https://www.docker.com/products/docker-desktop/).  
* **Git:** (Optional, if cloning from a Git repository).  
* **Terminal/Command Prompt:** You need access to a terminal or command prompt.

## **Setup**

1. **Get the Code:**  
   * If using Git: git clone \<Your repository URL\>  
   * Or, download this project's files as a ZIP and extract them.  
2. Navigate to Project Folder:  
   Open your terminal and change to the main project directory (the folder containing the docker-compose.yml file).  
   cd path/to/proyek-etl-lion

3. **Configure MySQL Password (IMPORTANT):**  
   * Open the docker-compose.yml file with a text editor.  
   * Find the lines containing MYSQL\_ROOT\_PASSWORD: (in three places: under services.db.environment, services.etl.environment, and services.db.healthcheck.test).  
   * **Replace the value 'minanabd'** (or any other default password) with a strong and secure MySQL root password of your choice.  
   * **Ensure the password is the same in all three places.**  
   * Save the docker-compose.yml file.  
4. **Prepare JSON Folder:**  
   * Ensure the json\_data/ folder exists in the main project directory.  
   * Place all required result-json-\*.json files inside the json\_data/ folder.

## **Running the Pipeline**

To build the Docker image (if it doesn't exist) and run both containers (db and etl) in the background:

docker-compose up --build -d

* \--build: Forces Docker to rebuild the etl image if there are changes to the Dockerfile or Python code. You can omit this after the first successful build if there are no code changes.  
* \-d: Runs the containers in detached mode (background).

Wait a moment (around 30-60 seconds) for the MySQL container to finish initializing and the etl container to start its first execution.

## **Verifying the Output**

1. Check Logs:  
   You can view the real-time logs from both containers with the command:  
   docker-compose logs \-f

   * Look for logs from etl\_processor | ... to see the execution status of the main pipeline (runs at startup, then every hour) and the bonus pipeline (runs at startup due to testing mode, then only on the first day of each month).  
   * Press Ctrl \+ C to exit the log follow mode.  
2. **Check Data Warehouse:**  
   * After the pipeline has run at least once, check the output/ folder in your project directory.  
   * You will find the lion\_warehouse.duckdb file.  
   * This file contains the results from both pipelines:  
     * retail\_transactions\_wh table (from the main pipeline).  
     * json\_metrics\_wh table (from the bonus pipeline).  
   * You can use tools like [DB Browser for SQLite](https://sqlitebrowser.org/) (which also supports DuckDB) or the Python duckdb library to open and inspect the contents of this file.

## **Stopping the Pipeline**

To stop and remove the running containers:

docker-compose down

This command **will not** delete your MySQL data (as it's stored in the mysql\_data volume) or the DuckDB warehouse file in the output/ folder.

If you want to **delete the MySQL data as well** (e.g., to start over from scratch), use:

docker-compose down \-v

*(The \-v flag will remove the mysql\_data volume)*. Remember to manually delete the files in output/ if you want a complete reset.