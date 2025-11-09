-- PostgreSQL Data Warehouse Schema
-- Star schema design for analytics-ready data

-- Dimension Tables

-- Time Dimension
CREATE TABLE IF NOT EXISTS dim_time (
    time_id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    week INTEGER NOT NULL,
    day INTEGER NOT NULL,
    hour INTEGER NOT NULL,
    minute INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_time_timestamp ON dim_time(timestamp);
CREATE INDEX idx_dim_time_year_month ON dim_time(year, month);

-- User Dimension
CREATE TABLE IF NOT EXISTS dim_user (
    user_id VARCHAR(255) PRIMARY KEY,
    username VARCHAR(255),
    email VARCHAR(255),
    first_name VARCHAR(255),
    last_name VARCHAR(255),
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    is_active BOOLEAN DEFAULT TRUE,
    etl_updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_user_username ON dim_user(username);
CREATE INDEX idx_dim_user_email ON dim_user(email);

-- Device Dimension
CREATE TABLE IF NOT EXISTS dim_device (
    device_id VARCHAR(255) PRIMARY KEY,
    device_type VARCHAR(100),
    device_name VARCHAR(255),
    manufacturer VARCHAR(255),
    model VARCHAR(255),
    os_version VARCHAR(100),
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    is_active BOOLEAN DEFAULT TRUE,
    etl_updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_device_type ON dim_device(device_type);
CREATE INDEX idx_dim_device_manufacturer ON dim_device(manufacturer);

-- Product Dimension (for orders)
CREATE TABLE IF NOT EXISTS dim_product (
    product_id VARCHAR(255) PRIMARY KEY,
    product_name VARCHAR(255),
    category VARCHAR(100),
    price DECIMAL(10, 2),
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    is_active BOOLEAN DEFAULT TRUE,
    etl_updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_product_category ON dim_product(category);

-- Fact Tables

-- Orders Fact Table
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id VARCHAR(255) PRIMARY KEY,
    user_id VARCHAR(255) NOT NULL REFERENCES dim_user(user_id),
    product_id VARCHAR(255) REFERENCES dim_product(product_id),
    time_id INTEGER REFERENCES dim_time(time_id),
    quantity INTEGER NOT NULL DEFAULT 1,
    unit_price DECIMAL(10, 2) NOT NULL,
    total_amount DECIMAL(10, 2) NOT NULL,
    order_status VARCHAR(50) NOT NULL,
    payment_method VARCHAR(100),
    shipping_address TEXT,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL,
    etl_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    cdc_operation VARCHAR(20) NOT NULL, -- INSERT, UPDATE, DELETE
    cdc_timestamp TIMESTAMP NOT NULL
);

CREATE INDEX idx_fact_orders_user_id ON fact_orders(user_id);
CREATE INDEX idx_fact_orders_time_id ON fact_orders(time_id);
CREATE INDEX idx_fact_orders_product_id ON fact_orders(product_id);
CREATE INDEX idx_fact_orders_created_at ON fact_orders(created_at);
CREATE INDEX idx_fact_orders_status ON fact_orders(order_status);

-- Devices Fact Table (for device activity/events)
CREATE TABLE IF NOT EXISTS fact_device_activity (
    activity_id VARCHAR(255) PRIMARY KEY,
    device_id VARCHAR(255) NOT NULL REFERENCES dim_device(device_id),
    user_id VARCHAR(255) REFERENCES dim_user(user_id),
    time_id INTEGER REFERENCES dim_time(time_id),
    activity_type VARCHAR(100) NOT NULL,
    activity_data JSONB,
    ip_address INET,
    location VARCHAR(255),
    created_at TIMESTAMP NOT NULL,
    etl_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    cdc_operation VARCHAR(20) NOT NULL,
    cdc_timestamp TIMESTAMP NOT NULL
);

CREATE INDEX idx_fact_device_activity_device_id ON fact_device_activity(device_id);
CREATE INDEX idx_fact_device_activity_user_id ON fact_device_activity(user_id);
CREATE INDEX idx_fact_device_activity_time_id ON fact_device_activity(time_id);
CREATE INDEX idx_fact_device_activity_type ON fact_device_activity(activity_type);
CREATE INDEX idx_fact_device_activity_created_at ON fact_device_activity(created_at);
CREATE INDEX idx_fact_device_activity_data ON fact_device_activity USING GIN(activity_data);

-- User Activity Fact Table
CREATE TABLE IF NOT EXISTS fact_user_activity (
    activity_id VARCHAR(255) PRIMARY KEY,
    user_id VARCHAR(255) NOT NULL REFERENCES dim_user(user_id),
    time_id INTEGER REFERENCES dim_time(time_id),
    activity_type VARCHAR(100) NOT NULL,
    activity_data JSONB,
    session_id VARCHAR(255),
    device_id VARCHAR(255) REFERENCES dim_device(device_id),
    created_at TIMESTAMP NOT NULL,
    etl_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    cdc_operation VARCHAR(20) NOT NULL,
    cdc_timestamp TIMESTAMP NOT NULL
);

CREATE INDEX idx_fact_user_activity_user_id ON fact_user_activity(user_id);
CREATE INDEX idx_fact_user_activity_time_id ON fact_user_activity(time_id);
CREATE INDEX idx_fact_user_activity_type ON fact_user_activity(activity_type);
CREATE INDEX idx_fact_user_activity_created_at ON fact_user_activity(created_at);
CREATE INDEX idx_fact_user_activity_session_id ON fact_user_activity(session_id);
CREATE INDEX idx_fact_user_activity_data ON fact_user_activity USING GIN(activity_data);

-- CDC Events Log (for tracking and debugging)
CREATE TABLE IF NOT EXISTS cdc_events_log (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(255) UNIQUE NOT NULL,
    collection_name VARCHAR(255) NOT NULL,
    document_id VARCHAR(255) NOT NULL,
    operation VARCHAR(20) NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(50) NOT NULL DEFAULT 'processed',
    error_message TEXT,
    event_data JSONB
);

CREATE INDEX idx_cdc_events_log_collection ON cdc_events_log(collection_name);
CREATE INDEX idx_cdc_events_log_document_id ON cdc_events_log(document_id);
CREATE INDEX idx_cdc_events_log_timestamp ON cdc_events_log(event_timestamp);
CREATE INDEX idx_cdc_events_log_status ON cdc_events_log(status);
CREATE INDEX idx_cdc_events_log_event_data ON cdc_events_log USING GIN(event_data);

-- Helper function to get or create time dimension entry
CREATE OR REPLACE FUNCTION get_or_create_time_id(p_timestamp TIMESTAMP)
RETURNS INTEGER AS $$
DECLARE
    v_time_id INTEGER;
    v_year INTEGER;
    v_quarter INTEGER;
    v_month INTEGER;
    v_week INTEGER;
    v_day INTEGER;
    v_hour INTEGER;
    v_minute INTEGER;
    v_day_of_week INTEGER;
    v_is_weekend BOOLEAN;
BEGIN
    -- Extract time components
    v_year := EXTRACT(YEAR FROM p_timestamp);
    v_quarter := EXTRACT(QUARTER FROM p_timestamp);
    v_month := EXTRACT(MONTH FROM p_timestamp);
    v_week := EXTRACT(WEEK FROM p_timestamp);
    v_day := EXTRACT(DAY FROM p_timestamp);
    v_hour := EXTRACT(HOUR FROM p_timestamp);
    v_minute := EXTRACT(MINUTE FROM p_timestamp);
    v_day_of_week := EXTRACT(DOW FROM p_timestamp);
    v_is_weekend := EXTRACT(DOW FROM p_timestamp) IN (0, 6);
    
    -- Try to get existing time_id
    SELECT time_id INTO v_time_id
    FROM dim_time
    WHERE timestamp = p_timestamp;
    
    -- If not found, insert new entry
    IF v_time_id IS NULL THEN
        INSERT INTO dim_time (
            timestamp, year, quarter, month, week, day, hour, minute,
            day_of_week, is_weekend
        ) VALUES (
            p_timestamp, v_year, v_quarter, v_month, v_week, v_day,
            v_hour, v_minute, v_day_of_week, v_is_weekend
        )
        ON CONFLICT (timestamp) DO NOTHING
        RETURNING time_id INTO v_time_id;
        
        -- If still NULL due to conflict, get the existing one
        IF v_time_id IS NULL THEN
            SELECT time_id INTO v_time_id
            FROM dim_time
            WHERE timestamp = p_timestamp;
        END IF;
    END IF;
    
    RETURN v_time_id;
END;
$$ LANGUAGE plpgsql;

