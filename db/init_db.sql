-- Table 1: Aggregated temperature/humidity metrics per building/window
CREATE TABLE IF NOT EXISTS building_metrics (
    id SERIAL PRIMARY KEY,
    building VARCHAR(50) NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    avg_temperature DOUBLE PRECISION,
    avg_humidity DOUBLE PRECISION,
    max_temperature DOUBLE PRECISION,
    min_temperature DOUBLE PRECISION,
    -- without duplicates
    CONSTRAINT uq_building_metrics_window UNIQUE (building, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_building_metrics_building_start
    ON building_metrics (building, window_start DESC);


-- Table 2: Aggregated air-quality metrics per building/window
CREATE TABLE IF NOT EXISTS air_quality_metrics (
    id SERIAL PRIMARY KEY,
    building VARCHAR(50) NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    avg_co2_ppm DOUBLE PRECISION,
    avg_pm25_ugm3 DOUBLE PRECISION,
    max_co2_ppm DOUBLE PRECISION,
    max_pm25_ugm3 DOUBLE PRECISION,
    CONSTRAINT uq_air_quality_metrics_window UNIQUE (building, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_air_quality_metrics_building_start
    ON air_quality_metrics (building, window_start DESC);

