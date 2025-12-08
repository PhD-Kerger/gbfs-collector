# GBFS Collector

- [GBFS Collector](#gbfs-collector)
  - [Features](#features)
  - [Supported GBFS Feeds](#supported-gbfs-feeds)
    - [High-Frequency Feeds (Parquet Output)](#high-frequency-feeds-parquet-output)
    - [Standard Feeds (Compressed Archive Output)](#standard-feeds-compressed-archive-output)
  - [Quick Start](#quick-start)
    - [Prerequisites](#prerequisites)
    - [Configuration](#configuration)
    - [Running with Docker](#running-with-docker)
    - [Development Setup](#development-setup)
  - [Architecture](#architecture)
    - [Data Flow](#data-flow)
    - [Directory Structure](#directory-structure)
    - [Monitoring and Logs](#monitoring-and-logs)
  - [Related Projects](#related-projects)

A data collector for General Bikeshare Feed Specification (GBFS) feeds. This tool automatically collects, processes, and stores mobility data from bike-sharing and micro-mobility providers in both JSON and Parquet formats.

## Features

- **Multi-version GBFS Support**: Compatible with GBFS v2.3 and v3.0 specifications
- **Automated Scheduling**: Configurable cron-based data collection for different feed types
- **Data Compression**: Converts high-frequency feeds (vehicle_status, free_bike_status) to efficient Parquet format
- **Archive Management**: Compresses other feeds to tar.gz for long-term storage
- **Remote Storage**: Automatically moves processed data to Samba/SMB shares
- **Hot Configuration Reload**: Updates collection schedules without service restart
- **Production Ready**: Dockerized with comprehensive logging and error handling

## Supported GBFS Feeds

Overall, all feeds that are avaialable in GBFS specification are supported. We differentiate between high-frequency feeds that are stored in Parquet format and standard feeds that are archived.

### High-Frequency Feeds (Parquet Output)

High-frequency feeds are collected more frequently and stored in Parquet format for efficient querying and analysis. These feeds include:

- `vehicle_status` - Real-time vehicle locations and availability
- `free_bike_status` - Station-free bike availability (GBFS v2.3)

### Standard Feeds (Compressed Archive Output)

Standard feeds are collected less frequently and stored in compressed archive format for long-term storage. These feeds include:

- `system_information` - Basic system details
- `station_information` - Station locations and details
- `station_status` - Station availability and capacity
- `system_pricing_plans` - Pricing structure
- `system_regions` - Service area definitions
- `vehicle_types` - Available vehicle categories
- `geofencing_zones` - Restricted or special areas
- `system_alerts` - Service announcements
- `gbfs_versions` - Available API versions
- `system_calendar` - Service calendar (v2.3)
- `system_hours` - Operating hours (v2.3)

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Go 1.24+ (for development)

### Configuration

1. Copy the example configuration:

   ```bash
   cp example.values.yaml values.yaml
   ```

2. Edit `values.yaml` with your GBFS endpoints:

   ```yaml
   targets:
     - name: "your-provider"
       baseurl: "https://api.provider.com/gbfs"
       cron:
         vehicle_status: "* * * * *"          # Every minute
         system_information: "0 12 * * *"     # Daily at noon
         station_information: "0 12 * * *"    # Daily at noon
       compression_cron: "15 0 * * *"         # Daily compression at 00:15
       headers:                               # Optional authentication
         "Authorization": "Bearer your-token"
   
   output_root_path_json: "/app/output-json"
   output_root_path_parquet: "/app/output-parquet"
   
   # Optional: Samba/SMB remote storage
   SMB_address: '192.168.1.100:445'
   SMB_username: 'your-username'
   SMB_password: 'your-password'
   SMB_workgroup: 'WORKGROUP'
   SMB_path_to_mount: 'data-share'
   SMB_path_inside_mount: 'gbfs-data'
   move_parquet_files_to_samba_share_cron_expression: '0 2 * * *'
   ```

### Running with Docker

1. Build the image:

   ```bash
   docker build -t gbfs-scraper:latest .
   ```

2. Run with Docker Compose:

   ```bash
   docker-compose up -d
   ```

### Development Setup

1. Clone the repository:

   ```bash
   git clone https://github.com/PhD-Kerger/gbfs-collector.git
   cd gbfs-collector
   ```

2. Install dependencies:

   ```bash
   go mod download
   ```

3. Run locally:

   ```bash
   go run main.go
   ```

## Architecture

### Data Flow

```text
GBFS Endpoints → JSON Storage → Data Processing → Parquet/Archive → Optional SMB Transfer
```

1. **Collection**: Scheduled HTTP requests to GBFS endpoints
2. **Storage**: Raw JSON files organized by date and timestamp
3. **Processing**:
   - High-frequency feeds → Parquet with columnar compression
   - Other feeds → tar.gz archives
4. **Transfer**: Optional automated upload to remote storage

### Directory Structure

```text
output-json/
├── provider-name/
│   ├── vehicle_status/
│   │   ├── 2024-10-30/
│   │   │   ├── 1698667200.json
│   │   │   └── 1698667260.json
│   │   └── 2024-10-31/
│   └── system_information/
│       └── 2024-10-30/
│           └── 1698667200.json

output-parquet/
├── provider-name/
│   ├── vehicle_status/
│   │   ├── 2024-10-30/
│   │   │   └── vehicle_status.parquet
│   │   └── 2024-10-31/
│   └── system_information/
│       ├── 2024-10-30.tar.gz
│       └── 2024-10-31.tar.gz
```

### Monitoring and Logs

The application provides structured logging with the following information:

- Configuration changes and reloads
- Feed collection status and errors
- Data processing progress
- Remote storage transfer status

Logs are written to both console and file (`./log` directory).

## Related Projects

- [GBFS JSON Schema](https://github.com/MobilityData/gbfs-json-schema) - Official GBFS specification and validation
- [MobilityData GBFS](https://github.com/MobilityData/gbfs) - GBFS specification documentation
