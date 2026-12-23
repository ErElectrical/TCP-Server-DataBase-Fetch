# TCP Server – Database Fetch

A Python-based multithreaded TCP server that retrieves production and coil-related information from a MariaDB database and sends the results to client applications over a TCP connection.

The server is designed to support industrial reporting and manufacturing information systems, where applications need to retrieve production records, coil information, historical measurements, and report data from a centralized database.

## Key Features

- **TCP communication:** Accepts client connections over TCP/IP.
- **Multithreaded processing:** Handles multiple client connections using separate threads.
- **MariaDB integration:** Connects to MariaDB through `pyodbc` and a configured ODBC DSN.
- **JSON requests:** Receives structured JSON requests from client applications.
- **Length-prefixed responses:** Sends response payloads with a 10-digit byte-length header.
- **Production reporting:** Supports regular, custom, trend, and day-wise report retrieval.
- **Coil information retrieval:** Supports coil ID, coil detail, and coil-name-based queries.
- **Database metadata caching:** Caches table column information to reduce repeated metadata queries.
- **Logging:** Uses Python logging with daily log rotation and 30 backup files.
- **Error handling:** Handles database connection failures, invalid JSON, socket timeouts, and query-processing errors.

## Technology Stack

| Component | Technology |
|---|---|
| Language | Python |
| Communication | TCP/IP Socket |
| Database | MariaDB |
| Database connectivity | pyodbc |
| Request format | JSON |
| Response format | UTF-8 text payload |
| Concurrency | Python threading |
| Logging | Python logging |
| Log rotation | TimedRotatingFileHandler |

## Architecture

```text
        Industrial Client Application
                  |
                  | TCP Connection
                  |
                  v
        Python TCP Fetch Server
             Port: 5007
                  |
                  v
          JSON Request Parser
                  |
                  v
          Request Type Handler
                  |
                  v
          MariaDB ODBC Connection
                  |
                  v
             MariaDB
                  |
                  v
          Query Result Processing
                  |
                  v
          UTF-8 Payload Generator
                  |
                  v
        10-Digit Length Prefix
                  |
                  v
        TCP Response to Client
```

## Repository Structure

```text
TCP-Server-DataBase-Fetch/
│
├── PythonServerDataBase_Fetch.py
├── PythonServerDataBaseFetch_old.py
└── PythonServerDataBase_Fetch backup on 21 jan.py
```

### Main application

`PythonServerDataBase_Fetch.py`

The primary server implementation. It handles incoming TCP connections, parses JSON requests, executes database queries, processes result sets, and returns responses.

The other Python files are historical or backup versions.

## Server Configuration

The current implementation defines the following configuration:

| Setting | Value |
|---|---|
| Host | `0.0.0.0` |
| Port | `5007` |
| Database DSN | `MariaDBServer` |
| Log file | `Fetchserver.log` |
| Maximum pending connections | `50` |
| Client socket timeout | `30 seconds` |
| Log rotation | Daily |
| Log backup count | `30` |

The server binds to all available network interfaces. Firewall rules should restrict access to trusted client systems.

## Supported Request Types

The server dispatches requests based on the `ReportType` field in the incoming JSON.

| Report type | Purpose |
|---|---|
| `Regular` | Retrieves production data associated with a report date and shift. |
| `Custom` | Handles custom reporting operations. |
| `Day` | Retrieves day-wise records and generates shift index information. |
| `coating_coil_getid` | Retrieves coating coil IDs and names for a production date. |
| `coating_coil_detail` | Retrieves detailed coating coil information. |
| `high_frequencyDataextraction` | Retrieves high-frequency measurement data. |
| `GetCoilTree` | Retrieves coil-related tree information. |
| `SampleDataInfo_DataExtraction` | Retrieves sample data information. |
| `FetchCoilInfoID` | Retrieves coil information using an ID. |
| `coating_coil_detail_CFrame` | Retrieves C-frame coating coil details. |
| `GetCoilInfoDaywise` | Retrieves coil information day-wise. |
| `CustomReport_Coating` | Processes custom coating reports. |
| `FetchCoilInfoIDWithSP` | Retrieves coil information using the corresponding ID and SP-related request logic. |
| `FetchCoilInfofromcoilName` | Retrieves coil information using a coil name. |

### Custom report operations

The `Custom` report type includes:

- `Trend` – Generates trend data using averaged measurement values over a specified date range. Supports zero-value neglect and configurable trend points.
- `GenrateReport` – Generates sampled and averaged report data grouped by coil.

## TCP Communication Protocol

The server uses a simple length-prefixed response protocol.

### Response structure

```text
[10-digit payload length][UTF-8 payload]
```

For example:

```text
0000000025
Column1,Column2
10,20
```

The length prefix represents the number of **bytes** in the payload, not the number of characters.

The client should:

1. Establish a TCP connection to the server.
2. Send a JSON request.
3. Read exactly 10 bytes to obtain the response length.
4. Parse the length as an integer.
5. Continue reading until the specified number of payload bytes has been received.
6. Decode the payload using UTF-8.

TCP is a stream protocol, so a client must not assume that one `recv()` call returns the complete response.

## Database Connectivity

The server uses:

```python
import pyodbc

DSN = "MariaDBServer"

db_conn = pyodbc.connect(
    f"DSN={DSN}",
    autocommit=False
)
```

Before running the application, configure the MariaDB ODBC driver and create an ODBC Data Source Name called `MariaDBServer` on the machine running the server.

The database connection must have appropriate permissions for the tables and operations being queried.

## Requirements

- Python 3.x
- MariaDB server
- MariaDB ODBC driver
- Configured ODBC DSN
- Network access between the client and server

### Python dependencies

```bash
pip install pyodbc
```

The other imported modules used by the main implementation are part of Python's standard library.

## Running the Server

Clone the repository:

```bash
git clone https://github.com/ErElectrical/TCP-Server-DataBase-Fetch.git
```

Navigate to the project:

```bash
cd TCP-Server-DataBase-Fetch
```

Install the dependency:

```bash
pip install pyodbc
```

Configure the `MariaDBServer` ODBC DSN, then start the server:

```bash
python PythonServerDataBase_Fetch.py
```

Expected startup output:

```text
DataBase fetch server started
server listening on 0.0.0.0:5007
```

## Logging

The server uses Python's logging framework with a `TimedRotatingFileHandler`.

- Log file: `Fetchserver.log`
- Rotation: Midnight every day
- Backup files: 30

This provides a record of database connection failures and server-side processing errors.

## Industrial Applications

This server can be used as a database retrieval layer for:

- Manufacturing Information Systems (MIS)
- Coil production reporting
- Coating line reporting
- High-frequency measurement extraction
- Production shift summaries
- Historical process-data analysis
- Industrial reporting applications

## Important Engineering Considerations

The current implementation is an operational starting point. Before deploying it in a larger or security-sensitive environment, consider:

- Validating table names and other dynamic SQL identifiers against an allowlist.
- Replacing the single `recv(4096)` request read with a proper message-framing mechanism.
- Implementing authentication and encrypted communication where required.
- Ensuring all CSV-like field values are escaped correctly.
- Reviewing transaction handling and connection cleanup.
- Adding structured request IDs and performance metrics.
- Moving host, port, DSN, and other configuration values into external configuration.

## Author

**Mohit Tanwar**

GitHub: https://github.com/ErElectrical

Repository: https://github.com/ErElectrical/TCP-Server-DataBase-Fetch

---

*This documentation describes the current main server implementation. Request fields and response formats should be verified against the corresponding client application before integrating a new client.*
