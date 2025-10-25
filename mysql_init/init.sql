CREATE DATABASE IF NOT EXISTS lion_parcel_db;

USE lion_parcel_db;

CREATE TABLE IF NOT EXISTS retail_transactions (
    id VARCHAR(255) PRIMARY KEY,       
    customer_id VARCHAR(255) NOT NULL,
    last_status VARCHAR(100),          
    pos_origin VARCHAR(100),
    pos_destination VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, 
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, 
    deleted_at TIMESTAMP NULL DEFAULT NULL      
);

INSERT INTO retail_transactions 
    (id, customer_id, last_status, pos_origin, pos_destination) 
VALUES
    ('LP1001', 'CUST-001', 'IN TRANSIT', 'CGK', 'SUB'),
    ('LP1002', 'CUST-002', 'DELIVERED', 'BDO', 'DPS'),
    ('LP1003', 'CUST-001', 'ON HOLD', 'JOG', 'MES'),
    ('LP1004', 'CUST-003', 'IN TRANSIT', 'SUB', 'CGK'),
    ('LP1005', 'CUST-004', 'PICKED UP', 'MES', 'BDO');

INSERT INTO retail_transactions 
    (id, customer_id, last_status, pos_origin, pos_destination, created_at, updated_at, deleted_at) 
VALUES
    ('LP1006', 'CUST-005', 'DONE', 'UPG', 'MKS', '2025-10-20 10:00:00', '2025-10-21 11:00:00', '2025-10-21 11:00:00');