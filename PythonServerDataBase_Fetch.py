import socket
import json
import pyodbc
import datetime
import time
import threading
import io
from queue import Queue
from datetime import datetime
import logging
from logging.handlers import TimedRotatingFileHandler
from datetime import datetime, timedelta

# Load configuration from appsettings.json
# with open("appsettings.json", "r") as config_file:
#     config = json.load(config_file)

HOST = '0.0.0.0'
PORT = 5007
DSN = "MariaDBServer"

log_file = "Fetchserver.log"

# Logging Setup
log_handler = TimedRotatingFileHandler(log_file, when='midnight', interval=1, backupCount=30)
log_handler.setFormatter(logging.Formatter('[%(asctime)s] %(levelname)s: %(message)s'))
logging.basicConfig(level=logging.DEBUG, handlers=[log_handler, logging.StreamHandler()])



# Globals
#db_pool = Queue(maxsize=POOL_SIZE)
table_columns_cache = {}
cache_lock = threading.Lock()

def parse_time(t):
    return datetime.strptime(t, "%d/%m/%Y %H:%M")


# utility: get cached column names for a table (thread-safe)
def get_table_columns(cursor, table):
    table_lower = table.strip().lower()
    with cache_lock:
        cols = table_columns_cache.get(table_lower)
    if cols:
        return cols

    # Not cached: fetch and cache
    cursor.execute(f"SELECT * FROM {table} LIMIT 1")
    cols = [column[0] for column in cursor.description]
    with cache_lock:
        table_columns_cache[table_lower] = cols
    return cols

# helper to convert row values to strings (bytes -> utf-8)
def convert_rows_to_strings(rows):
    # rows is list of tuples
    out = []
    for row in rows:
        out.append([ (val.decode('utf-8') if isinstance(val, bytes) else ("" if val is None else str(val))) for val in row ])
    return out

# helper to build CSV-like payload (headers + rows)
def build_payload_string(headers, rows_as_lists):
    # join with commas, rows with newline
    # ensure every value is safe by replacing newline/commas if needed (optional)
    sb = io.StringIO()
    sb.write(','.join(headers))
    sb.write('\n')
    for r in rows_as_lists:
        sb.write(','.join(r))
        sb.write('\n')
    payload = sb.getvalue().encode('utf-8')
    sb.close()
    return payload

# Handler for each client
def handle_client(client_conn, client_addr):
    client_conn.settimeout(30)  # prevent hangs
    print(f"[{datetime.now().isoformat()}] Connected: {client_addr}")
    try:
        # receive up to a reasonable chunk (if your clients send more, adjust loop)
        data = b""
        
        try:
            chunk = client_conn.recv(4096)
            if not chunk:
                return
            data += chunk
            # if client sends in multiple segments, either read until delimiter or assume one recv is enough
        except socket.timeout:
            print("Client recv timeout")
            return

        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        print(f"[{now}] Received {len(data)} bytes from {client_addr}")

        try:
            json_data = json.loads(data)
            print(f"Data recieved {json_data}")
        except json.JSONDecodeError:
            print("Invalid JSON received")
            return

        # quick map from your JSON structure
        table1 = json_data.get("Table1", "").strip()
        table2 = json_data.get("Table2", "").strip()
        report_date = json_data.get("ReportDate", "")
        shift_no = json_data.get("Shift_no", "")
        report_type = json_data.get("ReportType", "")

        # get pooled connection
        # db_conn = get_connection_from_pool(timeout=5)
        # if db_conn is None:
        #     print("No DB connection available in pool")
        #     client_conn.sendall(b"0000000000No DB connections available")
        #     return
        
        try:
            db_conn = pyodbc.connect(f"DSN={DSN}", autocommit=False)
            cursor = db_conn.cursor()
        except Exception as e:
            print(f"❌ Failed to connect to DB: {e}")
            logging.warning(f"❌ Failed to connect to DB: {e}")
            payloadb = b""
            client_conn.sendall(f"{len(payloadb):010}".encode('utf-8') + payloadb)
            return

        try:
            cursor = db_conn.cursor()

            if report_type == "Regular":
                # Parameterized query for IDs
                q_ids = f"""
                    SELECT id FROM {table1}
                    WHERE DATE(coil_produced_date) = ?
                    AND shift_no = ?
                """
                cursor.execute(q_ids, (report_date, shift_no))
                id_rows = cursor.fetchall()
                forg_key_ids = [str(r[0]) for r in id_rows]
                print(forg_key_ids)

                if forg_key_ids:
                    # fetch columns efficiently (cached)
                    columns = get_table_columns(cursor, table2)
                    excluded_columns = {'Id_Primary', 'coil_id_Forg_key', 'Shift_No'}
                    selected_columns = [col for col in columns if col not in excluded_columns]
                    columns_str = ", ".join(selected_columns)

                    # Use parameterized IN-clause: build placeholders
                    # pyodbc doesn't accept list directly for IN, so craft string safely assuming IDs are integers
                    id_str = ",".join(forg_key_ids)

                    query = f"SELECT {columns_str} FROM {table2} WHERE coil_id_Forg_key IN ({id_str})"
                    cursor.execute(query)
                    rows = cursor.fetchall()
                    rows_converted = convert_rows_to_strings(rows)
                    rows_with_header = [selected_columns] + rows_converted
                    payload = build_payload_string(selected_columns, rows_converted)
                    #print(payload)
                    length_prefix = f"{len(payload):010}".encode('utf-8')
                    client_conn.sendall(length_prefix + payload)
                else:
                    # No ids: query table2 based on created_at and shift
                    columns = get_table_columns(cursor, table2)
                    excluded_columns = {'Id_Primary', 'coil_id_Forg_key', 'Shift_No'}
                    selected_columns = [col for col in columns if col not in excluded_columns]
                    columns_str = ", ".join(selected_columns)

                    query = f"""
                        SELECT {columns_str}
                        FROM {table2}
                        WHERE DATE(Created_At) = ?
                        AND shift_no = ?
                    """
                    cursor.execute(query, (report_date, shift_no))
                    rows = cursor.fetchall()
                    if not rows:
                        # send empty result header
                        payload = build_payload_string(selected_columns, [])
                        client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)
                    else:
                        rows_converted = convert_rows_to_strings(rows)
                        payload = build_payload_string(selected_columns, rows_converted)
                        client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)

            elif report_type == "Custom":
                custom_type = json_data.get("CustomReportType", "")
                if custom_type == "Trend":
                    report_date2 = json_data.get("ReportDate2", "")
                    ZeroNeglect = json_data.get("Zero neglect", "F")
                    trend_point = int(json_data.get("TrendPoint", 1) or 1)

                    # get float columns from table2 (by checking cursor.description types)
                    cursor.execute(f"SELECT * FROM {table2} LIMIT 1")
                    float_columns = [col[0] for col in cursor.description if col[1] in (float,)]
                    if not float_columns:
                        # fallback: select all if detection fails
                        cursor.execute(f"SELECT * FROM {table2} LIMIT 1")
                        float_columns = [col[0] for col in cursor.description]

                    # build avg expression
                    if ZeroNeglect == "T":
                        avg_expr = [
                            f"ROUND(AVG(CASE WHEN CAST({col} AS FLOAT) != 0 THEN CAST({col} AS FLOAT) END), 3) AS averaged_{col}"
                            for col in float_columns
                        ]
                    else:
                        avg_expr = [f"ROUND(AVG({col}), 3) AS averaged_{col}" for col in float_columns]

                    avg_sql = ",\n".join(avg_expr)

                    query = f"""
                    WITH ranked_data AS (
                        SELECT {', '.join(float_columns)}, Created_At,
                               ROW_NUMBER() OVER (ORDER BY Created_At) as row_num,
                               COUNT(*) OVER () as total_rows
                        FROM {table2}
                        WHERE Created_At BETWEEN ? AND ?
                    ),
                    grouped_data AS (
                        SELECT FLOOR((row_num - 1) / NULLIF((total_rows / {trend_point}), 0)) as intervalm,
                               {', '.join(float_columns)}, Created_At
                        FROM ranked_data
                    )
                    SELECT {avg_sql}, MAX(Created_At) AS max_timestamp
                    FROM grouped_data
                    GROUP BY intervalm
                    ORDER BY intervalm
                    """
                    cursor.execute(query, (report_date, report_date2))
                    rows = cursor.fetchall()
                    columns = [col[0] for col in cursor.description]
                    rows_converted = convert_rows_to_strings(rows)
                    payload = build_payload_string(columns, rows_converted)
                    client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)

                elif custom_type == "GenrateReport":
                    report_date2 = json_data.get("ReportDate2", "")
                    # Build aggregated report as in your original logic but optimized similarly
                    cursor.execute(f"SELECT * FROM {table2} LIMIT 1")
                    desc = cursor.description
                    all_columns = [col[0] for col in desc]
                    excluded_cols = {'Id_Primary', 'Created_At', 'coil_id_Forg_key', 'Shift_No'}
                    selected_cols = [col for col in all_columns if col not in excluded_cols]

                    float_columns = [col[0] for col in desc if col[1] in (float,)]
                    avg_expr = [f"ROUND(AVG({col}), 3) AS averaged_{col}" for col in float_columns]
                    avg_sql = ",\n".join(avg_expr) if avg_expr else ""

                    # Build sample_sql using selected_cols (similar to your approach)
                    sample_sql = ",\n    ".join([
                        f"MAX(CASE WHEN row_num % 10 = 1 THEN {col} END) AS sample_{col}"
                        for col in selected_cols + ['Shift_No', 'Created_At']
                    ])

                    select_clause = (
                        "a.coil_id_Forg_key,\n  " +
                        ",\n  ".join([f"s.sample_{col}" for col in selected_cols]) +
                        (",\n  " + ",\n  ".join([f"a.averaged_{col}" for col in selected_cols if col in float_columns]) if avg_expr else "")
                        + ",\n  s.sample_Shift_No,\n  s.sample_Created_At"
                    )

                    query = f"""
                    WITH ranked_data AS (
                        SELECT coil_id_Forg_key, Shift_No, Created_At, {', '.join(selected_cols)},
                        ROW_NUMBER() OVER (PARTITION BY coil_id_Forg_key ORDER BY Created_At) as row_num,
                        FLOOR((ROW_NUMBER() OVER (PARTITION BY coil_id_Forg_key ORDER BY Created_At) - 1) / 10) AS group_num
                        FROM {table2}
                        WHERE Created_At BETWEEN ? AND ?
                    ),
                    averaged_data AS (
                        SELECT coil_id_Forg_key, group_num,
                        {avg_sql}
                        FROM ranked_data
                        GROUP BY coil_id_Forg_key, group_num
                    ),
                    sampled_data AS (
                        SELECT coil_id_Forg_key, group_num,
                        {sample_sql}
                        FROM ranked_data
                        GROUP BY coil_id_Forg_key, group_num
                    )
                    SELECT {select_clause}
                    FROM averaged_data a
                    JOIN sampled_data s
                    ON a.coil_id_Forg_key = s.coil_id_Forg_key AND a.group_num = s.group_num
                    ORDER BY a.coil_id_Forg_key, a.group_num;
                    """
                    cursor.execute(query, (report_date, report_date2))
                    rows = cursor.fetchall()
                    columns = [col[0] for col in cursor.description]
                    rows_converted = convert_rows_to_strings(rows)
                    payload = build_payload_string(columns, rows_converted)
                    client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)

                else:
                    # unknown custom type
                    payload = b""
                    client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)

            elif report_type == "Day":
                #, 'Shift_No'
                columns = get_table_columns(cursor, table2)
                print(f" Day report triggered {columns}")
                excluded_columns = {'Id_Primary', 'coil_id_Forg_key'}
                selected_columns = [col for col in columns if col not in excluded_columns]
                columns_str = ", ".join(selected_columns)
                columns_array = [col.strip() for col in columns_str.split(",")]
                shift_idx = columns_array.index("Shift_No")
                
                query = f"""
                    SELECT {columns_str}
                    FROM {table2}
                    WHERE CAST(Created_At AS DATE) = CAST(? AS DATE)
                    ORDER BY Shift_No, Created_At
                """
                
                print(query)
                #ORDER BY Shift_No, Created_At
                cursor.execute(query, (report_date,))
                rows = cursor.fetchall()
                if not rows:
                    payload = build_payload_string(selected_columns, [])
                else:
                    # rows_converted = convert_rows_to_strings(rows)
                    # payload = build_payload_string(selected_columns, rows_converted)
                   full_rows_converted = convert_rows_to_strings(rows) 
                   full_data_payload = build_payload_string(selected_columns, full_rows_converted)
                   shift_summary = []
                   current_shift = None
                   start_idx = None
                   for idx, row in enumerate(rows, start=1):
                       shift_no = row[shift_idx]  # Shift_No is last column
                       if current_shift is None:
                          current_shift = shift_no
                          start_idx = idx
                       elif shift_no != current_shift:
                            shift_summary.append([current_shift, start_idx, idx - 1])
                            current_shift = shift_no
                            start_idx = idx
                            
                   if current_shift is not None:
                       shift_summary.append([current_shift, start_idx, len(rows)])
                       
                   shift_headers = ["Shift_No", "Start_Index", "End_Index"]
                   summary_rows_converted = convert_rows_to_strings(shift_summary)
                   shift_summary_payload = build_payload_string(shift_headers, summary_rows_converted)

                   # --- Combine both sections ---
                   payload_bytes = (
                        full_data_payload.decode('utf-8') +
                        "--- SHIFT SUMMARY ---\n" + shift_summary_payload.decode('utf-8')
                   )
                   #SHIFT SUMMARY shift_summary_payload.decode('utf-8')
                   payload = payload_bytes.encode('utf-8')

                client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)
            
            elif report_type == "coating_coil_getid":
                query = f"""
                    SELECT Id, coil_name
                    FROM {table1}
                    WHERE CAST(coil_produced_date AS DATE) = CAST(? AS DATE)
                    ORDER BY coil_produced_date
                """
                cursor.execute(query, (report_date,))
                rows = cursor.fetchall()
                print(rows)
                selected_columns = ["Id", "coil_name","coil_produced_date"]

                if not rows:
                # Send only headers if no data
                   payload = build_payload_string(selected_columns, [])
                else:
                   rows_converted = convert_rows_to_strings(rows)
                   payload = build_payload_string(selected_columns, rows_converted)

                # Step 3: Send to client (same as Regular type)
                length_prefix = f"{len(payload):010}".encode('utf-8')
                client_conn.sendall(length_prefix + payload)

            elif report_type == "coating_coil_detail":
                coil_id_forg_key = json_data.get("coil_id_Forg_Key", "").strip()
                print(coil_id_forg_key)
                
               
                
                columns = get_table_columns(cursor, table2)
                excluded_columns = {'Id_Primary', 'coil_id_Forg_key','Created_At'}
                selected_columns = [col for col in columns if col not in excluded_columns]
                columns_str = ", ".join(selected_columns)
                
                query = f"""
                  SELECT {columns_str}
                  FROM {table2}
                  WHERE coil_id_Forg_key = ?
                  ORDER BY Created_At ASC
                """
                
                cursor.execute(query, (coil_id_forg_key,))
                rows = cursor.fetchall()
                print(rows)
                
                if not rows:
                # Send only headers if no data
                   payload_fullDetail = build_payload_string(selected_columns, [])
                else:
                   rows_converted = convert_rows_to_strings(rows)
                   payload_fullDetail = build_payload_string(selected_columns, rows_converted)
                   
                columns_parent = get_table_columns(cursor, table1)
                excluded_columns_parent = {'id'}
                selected_columns_parent = [col for col in columns_parent if col not in excluded_columns_parent]
                columns_str_parent = ", ".join(selected_columns_parent)

                parent_query = f"""
                   SELECT {columns_str_parent}
                   FROM {table1}
                   WHERE id = ?
                """
                cursor.execute(parent_query, (coil_id_forg_key,))
                rows_parent = cursor.fetchall()
                print(rows_parent)
                
                if not rows_parent:
                # Send only headers if no data
                   payload_basic = build_payload_string(selected_columns_parent, [])
                else:
                   rows_converted_parent = convert_rows_to_strings(rows_parent)
                   payload_basic = build_payload_string(selected_columns_parent, rows_converted_parent)
                   
                payload_text = (
                    payload_fullDetail.decode('utf-8')
                    + "\n--- COIL BASIC DATA ---\n"
                    + payload_basic.decode('utf-8')
                )
                print(payload_text)
                
                payload = payload_text.encode('utf-8')
                
                

                # Step 3: Send to client (same as Regular type)
                length_prefix = f"{len(payload):010}".encode('utf-8')
                client_conn.sendall(length_prefix + payload)
            
            elif report_type == "high_frequencyDataextraction":
                coil_name = json_data.get("coil_name", "").strip()
                frg_key =  json_data.get("coil_id_Forg_key", "").strip()
                start_str = json_data.get("start_time", "").strip()     # "23/02/2026 11:05"
                end_str   = json_data.get("end_time", "").strip() 

                start_time = None
                end_time   = None

                try:
                    if start_str and end_str:
                        start_time = parse_time(start_str)
                        end_time   = parse_time(end_str) + timedelta(seconds=59)   # cover full minute
                except Exception as e:
                    print("⚠ Invalid datetime received:", e)
                selected_columns_high_frequencyDataextraction = ['Average_Thickness','Coil_Length','Speed','Created_At']
                # q_ids = f"""
                #     SELECT id FROM {table1}
                #     WHERE DATE(coil_produced_date) = ?
                #     AND coil_name = ?
                # """
                # cursor.execute(q_ids, (report_date, coil_name))
                # id_rows = cursor.fetchall()
                # forg_key_ids = [str(r[0]) for r in id_rows]
                # print(forg_key_ids)
                if frg_key :
                    #id_str = ",".join(forg_key_ids)

                    # query = f"SELECT Average_Thickness,Coil_Length,Speed,Created_At  FROM {table2}  WHERE coil_id_Forg_key = ?"
                    # cursor.execute(query, (frg_key,))
                    # rows = cursor.fetchall()
                    # rows_converted = convert_rows_to_strings(rows)
                    # rows_with_header = [selected_columns_high_frequencyDataextraction] + rows_converted
                    # payload = build_payload_string(selected_columns_high_frequencyDataextraction, rows_converted)
                    # print(payload)

                    query = f"""
                    SELECT Average_Thickness, Coil_Length, Speed, Created_At
                    FROM {table2}
                    WHERE coil_id_Forg_key = ?
                    """
                    params = [frg_key]

                    if start_time and end_time:
                        query += " AND Created_At BETWEEN ? AND ?"
                        params.extend([start_time, end_time])

                    query += " ORDER BY Created_At ASC"

                    cursor.execute(query, tuple(params))
                    rows = cursor.fetchall()

                    rows_converted = convert_rows_to_strings(rows)
                    payload = build_payload_string(
                        selected_columns_high_frequencyDataextraction,
                        rows_converted
                    )
                    print(payload)
                    
                else:
                    payload = build_payload_string(selected_columns_high_frequencyDataextraction, [])
                
                length_prefix = f"{len(payload):010}".encode('utf-8')
                client_conn.sendall(length_prefix + payload)
                
            elif report_type == "GetCoilTree":
                print("Coil tree request")
                
                selected_columns_CoilTree = ['id','coil_name','coil_produced_date']
                

                # SQL → Get last 1 month data
                q_ids = f"""
                    SELECT id,coil_name,coil_produced_date FROM {table1}
                    WHERE coil_produced_date >= DATE_SUB(NOW() , INTERVAL 1 MONTH)
                    ORDER BY DATE(coil_produced_date) DESC, coil_produced_date asc
                """
                cursor.execute(q_ids)
                rows = cursor.fetchall()
                print(rows)
                
                if not rows:
                    empty_tree = "[]"
                    empty_table = build_payload_string(selected_columns_CoilTree, []).decode("utf-8")

                    payload_text = (
                            empty_table +
                            "\n\n--- Coil Tree DATA ---\n" +
                            empty_tree
                    )

                    payload = payload_text.encode("utf-8")
                    prefix = f"{len(payload):010}".encode("utf-8")
                    client_conn.sendall(prefix + payload)
                    return

                final_rows = []

                # Convert rows → add formatted date "dd-mm-yyyy"
                for r in rows:
                     Forg_key = str(r[0])
                     coilnm = str(r[1])
                     coil_date = r[2]
                     

               
                     date_str = coil_date.strftime("%d-%m-%Y")
                
                     row = [
                      Forg_key,
                      coilnm,
                      date_str,
                     
                      
                       
                     ]
                     final_rows.append(row)
                     
                # 2. Group data by date
                from collections import defaultdict
                grouped = defaultdict(list)

                for r in rows:
                    date_key = r[2].strftime("%d-%m-%Y")
                    grouped[date_key].append(f'{r[0]} - {r[1]}')

               
                info_tree_lines = []
                for date_key in sorted(grouped.keys(), reverse=True):
                    coil_line = ", ".join(grouped[date_key])
                    info_tree_lines.append(f"{date_key}\t{coil_line}")

                info_tree_tsv = "\n".join(info_tree_lines)
    
                        
                

        

                
                rows_converted = convert_rows_to_strings(final_rows)
                
                
                # Add headers
                rows_with_header = [selected_columns_CoilTree] + rows_converted

                payload_text = (
                   build_payload_string(selected_columns_CoilTree, rows_converted).decode("utf-8") +
                   "\n\n--- Coil Tree DATA ---\n" +
                   info_tree_tsv
                )
                
               
                
                
                payload = payload_text.encode("utf-8")
                print(payload)
                
                length_prefix = f"{len(payload_text):010}".encode('utf-8')
                client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)
                
            elif report_type == "SampleDataInfo_DataExtraction":
                
                print("Sample Data info extraction")
                
                month_map = {
                    "january": 1, "february": 2, "march": 3, "april": 4,
                    "may": 5, "june": 6, "july": 7, "august": 8,
                    "september": 9, "october": 10, "november": 11, "december": 12
                }
                
                sample_month = json_data.get("Month", "").strip().lower()
                sample_year = json_data.get("Year", "").strip()
                
                sample_month_no = month_map.get(sample_month, None)

                if sample_month_no is None:
                    print("Invalid month received:", sample_month)
                    # optional: send empty payload or error response here
                    sample_month_no = 1
                
                start_date = datetime(int(sample_year), int(sample_month_no), 1)
                print(start_date)
                
                if sample_month_no == 12:
                    end_date = datetime(int(sample_year) + 1, 1, 1)
                    print(end_date)
                else:
                    end_date = datetime(int(sample_year), sample_month_no + 1, 1)
                    print(end_date)
                    
                selected_columns_sampledata = ['Created_At','Sample_Average','sample_setpoint','sample_voltage','Gauge_Factor']
                    
                query = f"""
                    SELECT DATE_FORMAT(Created_At, '%Y-%m-%d %H:%i:%s') AS Created_At,
                    Sample_Avg ,
                    sample_setpoint,
                    sample_voltage,
                    Gauge_Factor
                    FROM {table2}
                    WHERE Created_At >= ?
                    AND   Created_At < ?
                """
                
                print(query)
                
                cursor.execute(query, (start_date, end_date))
                rows = cursor.fetchall()
                
                print(rows)
                
                if not rows:
                # Send only headers if no data
                   payload = build_payload_string(selected_columns_sampledata, [])
                else:
                   rows_converted = convert_rows_to_strings(rows)
                   payload = build_payload_string(selected_columns_sampledata, rows_converted)

                # Step 3: Send to client (same as Regular type)
                length_prefix = f"{len(payload):010}".encode('utf-8')
                client_conn.sendall(length_prefix + payload)
            
                
            elif report_type == "FetchCoilInfoID":
                print("Fetch coil info trigrred ")
                Threshold = json_data.get("Threshold", "").strip().lower()
                print(Threshold)
                Limit_threshold = 50
                
                if Threshold == "last 200" :
                    Limit_threshold = 200
                    base_query = f"""
                    SELECT Id, coil_name, coil_produced_date
                    FROM {table1}                    
                    ORDER BY coil_produced_date desc 
                    Limit {Limit_threshold}
                    """
                elif Threshold == "last 500" :
                    Limit_threshold = 500
                    base_query = f"""
                    SELECT Id, coil_name, coil_produced_date
                    FROM {table1}                    
                    ORDER BY coil_produced_date desc 
                    Limit {Limit_threshold}
                    """
                elif Threshold == "last 500" :
                    Limit_threshold = 500
                    base_query = f"""
                    SELECT Id, coil_name, coil_produced_date
                    FROM {table1}                    
                    ORDER BY coil_produced_date desc 
                    Limit {Limit_threshold}
                    """
                elif Threshold == "fetch all" :
                    base_query = f"""
                    SELECT Id, coil_name, coil_produced_date
                    FROM {table1}                    
                    ORDER BY coil_produced_date desc                     
                    """
                else :
                    base_query = f"""
                    SELECT Id, coil_name, coil_produced_date
                    FROM {table1}                    
                    ORDER BY coil_produced_date desc 
                    Limit {Limit_threshold}
                    """
                    
                    
                    
               
                    
                   
                cursor.execute(base_query)
                rows = cursor.fetchall()
                print(rows)
                selected_columns = ["Id", "coil_name","coil_produced_date"]

                if not rows:
                # Send only headers if no data
                   payload = build_payload_string(selected_columns, [])
                else:
                   rows_converted = convert_rows_to_strings(rows)
                   payload = build_payload_string(selected_columns, rows_converted)

                # Step 3: Send to client (same as Regular type)
                length_prefix = f"{len(payload):010}".encode('utf-8')
                client_conn.sendall(length_prefix + payload)
                
            elif report_type == "coating_coil_detail_CFrame":
                coil_id_forg_key = json_data.get("coil_id_Forg_Key", "").strip()
                print(coil_id_forg_key)
                
               
                
                columns = get_table_columns(cursor, table2)
                excluded_columns = {'Id_Primary', 'coil_id_Forg_key'}
                selected_columns = [col for col in columns if col not in excluded_columns]
                columns_str = ", ".join(selected_columns)
                
                query = f"""
                  SELECT {columns_str}
                  FROM {table2}
                  WHERE coil_id_Forg_key = ?
                  ORDER BY Created_At ASC
                """
                
                cursor.execute(query, (coil_id_forg_key,))
                rows = cursor.fetchall()
                print(rows)
                
                if not rows:
                # Send only headers if no data
                   payload_fullDetail = build_payload_string(selected_columns, [])
                else:
                   rows_converted = convert_rows_to_strings(rows)
                   payload_fullDetail = build_payload_string(selected_columns, rows_converted)
                   
                columns_parent = get_table_columns(cursor, table1)
                excluded_columns_parent = {'id'}
                selected_columns_parent = [col for col in columns_parent if col not in excluded_columns_parent]
                columns_str_parent = ", ".join(selected_columns_parent)

                parent_query = f"""
                   SELECT {columns_str_parent}
                   FROM {table1}
                   WHERE id = ?
                """
                cursor.execute(parent_query, (coil_id_forg_key,))
                rows_parent = cursor.fetchall()
                print(rows_parent)
                
                if not rows_parent:
                # Send only headers if no data
                   payload_basic = build_payload_string(selected_columns_parent, [])
                else:
                   rows_converted_parent = convert_rows_to_strings(rows_parent)
                   payload_basic = build_payload_string(selected_columns_parent, rows_converted_parent)
                   
                payload_text = (
                    payload_fullDetail.decode('utf-8')
                    + "\n--- COIL BASIC DATA ---\n"
                    + payload_basic.decode('utf-8')
                )
                print(payload_text)
                
                payload = payload_text.encode('utf-8')
                
                

                # Step 3: Send to client (same as Regular type)
                length_prefix = f"{len(payload):010}".encode('utf-8')
                client_conn.sendall(length_prefix + payload)
                
            elif report_type == "GetCoilInfoDaywise":
                print("GetCoilInfoDaywise Triggred")
                query = f"""
                    SELECT Id, coil_name,coil_produced_date
                    FROM {table1}
                    WHERE CAST(coil_produced_date AS DATE) = CAST(? AS DATE)
                    ORDER BY coil_produced_date
                """
                cursor.execute(query, (report_date,))
                rows = cursor.fetchall()
                print(rows)
                selected_columns = ["Id", "coil_name","coil_produced_date"]

                if not rows:
                # Send only headers if no data
                   payload = build_payload_string(selected_columns, [])
                else:
                   rows_converted = convert_rows_to_strings(rows)
                   payload = build_payload_string(selected_columns, rows_converted)

                # Step 3: Send to client (same as Regular type)
                length_prefix = f"{len(payload):010}".encode('utf-8')
                client_conn.sendall(length_prefix + payload)


                
            elif report_type == "CustomReport_Coating":
                print("Cutom Report for coating triggred")
                
                report_date_from = json_data.get("ReportDate_From", "")
                report_date_To = json_data.get("ReportDate_To", "") 
                cst_val = float(json_data.get("Coating_setting_value", 0))
                print(cst_val)
                
                cursor.execute(f"""
                    SELECT id
                    FROM {table1}
                    WHERE coil_produced_date BETWEEN ? AND ?
                    ORDER BY coil_produced_date
                """, (report_date_from, report_date_To))

                ids = [row[0] for row in cursor.fetchall()]
                print(ids)
                
                results = []
                selected_columns = ["coil_id","Batch_code","Product_code","Opreator_Name","StartTime","EndTime"
                                   ,"SheetWidth","Length","Avg_speed" ,"Top Sp","Bottom Sp", "Total Sp",
                                   "Total weight","Top Avg","Bottom Avg","Top Edge 1","Bottom Edge 1","Top Center",
                                   "Bot Center","Top Edge 2","Bot Edge 2","Total Avg","Tri spot Top Avg","Tri spot Bot Avg"
                                   ,"Tri spot Total Avg"]
                                   
                for coil_id in ids:
                    cursor.execute(f""" 
                        SELECT
                        *
                        FROM {table2}
                        WHERE coil_id_Forg_key = ?            
                        ORDER BY Created_At
                    """, (coil_id,))
                    
                    row_child = cursor.fetchall()
                    
                    ignore_count = 5
                    if(len(row_child) <= (ignore_count * 2)):
                        print("not enough data ")
                        logging.info(f"❌ Not enough data")
                        continue
                    
                    row_child = row_child[ignore_count : -ignore_count]
                        
                    
                    columns_child = [column[0].lower() for column in cursor.description]
                                                    
                    
                    cursor.execute(f""" 
                        SELECT
                        *
                        FROM {table1}
                        WHERE id = ?
                        
                    """, (coil_id,))
                     
                    
                    row_parent = cursor.fetchone()

                    columns_parent = [column[0].lower() for column in cursor.description]
                    row_dict_parent = dict(zip(columns_parent, row_parent))
                    
                    UpperToI_Top = row_dict_parent["uppertoi_top"]
                    LowerTOI_Top =  row_dict_parent["lowertoi_top"]
                    UpperToI_Bottom = row_dict_parent["uppertoi_bottom"]
                    LowerTOI_Bottom = row_dict_parent["lowertoi_bottom"]
                        
                    avgupToI = (UpperToI_Top + UpperToI_Bottom) // 2
                    avglowToI = (LowerTOI_Bottom + LowerTOI_Top) // 2
                        
                    min_gsm = cst_val - avglowToI
                    max_gsm = cst_val + avgupToI
                    topavg_indexcal = columns_child.index("top_avg")
                    bottomavg_indexcal = columns_child.index("bot_avg") 
                    sheetwidth_indxcal = columns_child.index("sheet_width") 
                    length_indexcal = columns_child.index("length")
                    matched_length = 0.0 
                    matched_area = 0.0
                    all_within_limits = True
                    badsamplecount = 0
                    qualification_status = "QUALIFIED"
                    
                    
                        
                    for i in range(1,len(row_child)):
                        prev_row = row_child[i-1]
                        curr_row = row_child[i]
                        top = curr_row[topavg_indexcal]
                        bot = curr_row[bottomavg_indexcal]

                        if top is None or bot is None or top == 0 or bot == 0:
                            continue

                        gsm = top + bot

                        if min_gsm <= gsm <= max_gsm:
                             delta_len = abs(curr_row[length_indexcal] - prev_row[length_indexcal])
                             matched_length += delta_len
                             
                             sheetwidth_mm = curr_row[sheetwidth_indxcal]
                             sheetwidth_m =  sheetwidth_mm / 1000.0
                             
                             delta_area = delta_len * sheetwidth_m
                             matched_area += delta_area
                        else:
                             
                             all_within_limits = False
                             badsamplecount += 1
                             
                        if all_within_limits:
                            qualification_status = "QUALIFIED"
                        else:
                            qualification_status = "NOT QUALIFIED"
                             
                             

                             
                    
                    
                    if(len(row_child) > 0):
                        

                        
                        
                        #print(f" {avgupToI},{avglowToI}")
                        
                        total_row_len = len(row_child)
                        midindex = total_row_len // 2
                    
                        created_at_index = columns_child.index("created_at")
                        end_time = row_child[-1][created_at_index]
                    
                        length_index = columns_child.index("length")
                        length = row_child[-1][length_index]
                    
                        speed_index = columns_child.index("line_speed")                                       
                        speeds = [row[speed_index] for row in row_child if row[speed_index] is not None]
                        avg_speed = sum(speeds) / len(speeds) if speeds else 0
                    
                        top_sp_indx = columns_child.index("top_setpoint")        
                        top_sp = row_child[midindex][top_sp_indx]
                    
                        bottom_sp_indx = columns_child.index("bot_setpoint")        
                        bottom_sp = row_child[midindex][bottom_sp_indx]
                    
                        Total_sp = float(bottom_sp or 0) + float(top_sp or 0)
                    
                        topavg_index = columns_child.index("top_avg")                                       
                        top_avgs = [row[topavg_index] for row in row_child if row[topavg_index] is not None]
                        top_avg = sum(top_avgs) / len(top_avgs) if top_avgs else 0
                    
                        bottomavg_index = columns_child.index("bot_avg")                                       
                        bottomavg_avgs = [row[bottomavg_index] for row in row_child if row[bottomavg_index] is not None]
                        bottomavg_avg = sum(bottomavg_avgs) / len(bottomavg_avgs) if bottomavg_avgs else 0
                    
                        topedge1_index = columns_child.index("mis_e1_top")                                       
                        topedge1_avgs = [row[topedge1_index] for row in row_child if row[topedge1_index] is not None]
                        topedge1_avg = sum(topedge1_avgs) / len(topedge1_avgs) if topedge1_avgs else 0
                    
                        bottomedge1_index = columns_child.index("mis_e1_bot")                                       
                        bottomedge1_avgs = [row[bottomedge1_index] for row in row_child if row[bottomedge1_index] is not None]
                        bottomedge1_avg = sum(bottomedge1_avgs) / len(bottomedge1_avgs) if bottomedge1_avgs else 0
                    
                        topcenter_index = columns_child.index("mis_c_top")                                       
                        topcenter_avgs = [row[topcenter_index] for row in row_child if row[topcenter_index] is not None]
                        topcenter_avg = sum(topcenter_avgs) / len(topcenter_avgs) if topcenter_avgs else 0
                    
                        Botcenter_index = columns_child.index("mis_c_bot")                                       
                        Botcenter_avgs = [row[Botcenter_index] for row in row_child if row[Botcenter_index] is not None]
                        Botcenter_avg = sum(Botcenter_avgs) / len(Botcenter_avgs) if Botcenter_avgs else 0
                    
                        Topedge2_index = columns_child.index("mis_e2_top")                                       
                        Topedge2_avgs = [row[Topedge2_index] for row in row_child if row[Topedge2_index] is not None]
                        Topedge2_avg = sum(Topedge2_avgs) / len(Topedge2_avgs) if Topedge2_avgs else 0
                    
                        Botedge2_index = columns_child.index("mis_e2_bot")                                       
                        Botedge2_avgs = [row[Botedge2_index] for row in row_child if row[Botedge2_index] is not None]
                        Botedge2_avg = sum(Botedge2_avgs) / len(Botedge2_avgs) if Botedge2_avgs else 0
                    
                        tot_avg = top_avg + bottomavg_avg
                    
                        trispottopavg_index = columns_child.index("t3_avg")                                       
                        trispottopavg_avgs = [row[trispottopavg_index] for row in row_child if row[trispottopavg_index] is not None]
                        trispottopavg_avg = sum(trispottopavg_avgs) / len(trispottopavg_avgs) if trispottopavg_avgs else 0
                    
                        trispotbotavg_index = columns_child.index("b3_avg")                                       
                        trispotbotavg_avgs = [row[trispotbotavg_index] for row in row_child if row[trispotbotavg_index] is not None]
                        trispotbotavg_avg = sum(trispotbotavg_avgs) / len(trispotbotavg_avgs) if trispotbotavg_avgs else 0

                        Trispottotalavg = trispotbotavg_avg + trispottopavg_avg
                    
                        speed_index = columns_child.index("line_speed")                                       
                        speeds = [row[speed_index] for row in row_child if row[speed_index] is not None]
                        avg_speed = sum(speeds) / len(speeds) if speeds else 0
                    
                        sheetwidth_indx = columns_child.index("sheet_width")        
                        sheetwidth = row_child[midindex][sheetwidth_indx]
                    

                    
                        tot_wt = (tot_avg * (sheetwidth / 1000) * length) /1000
                        tot_Area = length * (sheetwidth / 1000)
                        print(str(tot_wt))
                        
                        if qualification_status == "NOT QUALIFIED":
                            unqualified_length = length - matched_length
                            unqualified_area = tot_Area - matched_area
                        else :
                             unqualified_length = 0
                             unqualified_area = 0
                            
                    
                                            
                    
                        results.append({
                                "coil_id": row_dict_parent["coil_name"],
                                "Batch_code": row_dict_parent["batch_no"],
                                "Product_code": row_dict_parent["product"],
                                "Opreator_Name": row_dict_parent["op_name"],
                                "StartTime": str(row_dict_parent["coil_produced_date"]),
                                "EndTime": str(end_time),
                                "SheetWidth": row_dict_parent["width"],
                                "Length": format(length,".3f"),
                                "Avg_speed": format(avg_speed,".3f"),
                                "Top Sp":format(top_sp,".3f"),
                                "Bottom Sp": format(bottom_sp,".3f"),
                                "Total Sp": format(Total_sp, ".3f"),
                                "Top Avg": format(top_avg,".3f"),
                                "Bottom Avg":format(bottomavg_avg,".3f"),
                                "Top Edge 1": format(topedge1_avg,".3f"),
                                "Bottom Edge 1": format( bottomedge1_avg,".3f"),
                                "Top Center": format( topcenter_avg,".3f"),
                                "Bot Center": format(Botcenter_avg,".3f"),
                                "Top Edge 2": format(Topedge2_avg,".3f"),
                                "Bot Edge 2": format(Botedge2_avg,".3f"),
                                "Total Avg": format(tot_avg,".3f"),
                                "Tri spot Top Avg": format(trispottopavg_avg,".3f"),
                                "Tri spot Bot Avg": format(trispotbotavg_avg,".3f"),
                                "Tri spot Total Avg": format(Trispottotalavg,".3f"),
                                "UpperToI_Top": row_dict_parent["uppertoi_top"],
                                "LowerTOI_Top": row_dict_parent["lowertoi_top"],
                                "UpperToI_Bottom": row_dict_parent["uppertoi_bottom"],
                                "LowerTOI_Bottom": row_dict_parent["lowertoi_bottom"],
                                "Coil_Area": format(tot_Area, ".3f"),
                                "Qualified_length": format(matched_length, ".3f"),
                                "Qualified_Area": format(matched_area, ".3f"),
                                "Coil_status": qualification_status,
                                "UnQualified Length" : format(unqualified_length, ".3f"),
                                "UnQualified Area" : format(unqualified_area, ".3f"),
                                "Total weight": format(tot_wt, ".3f")                                 
                        })
                        print(results)
                    
                result_str = str(results)

                # Encode to bytes
                payload = result_str.encode("utf-8")

                # Send with length prefix
                length_prefix = f"{len(payload):010}".encode("utf-8")
                client_conn.sendall(length_prefix + payload)

            elif report_type == "FetchCoilInfoIDWithSP":

                print("Fetch coil info triggered")

                Threshold = json_data.get("Threshold", "").strip().lower()
                print(Threshold)

                Limit_threshold = 50

                if Threshold == "last 200":
                    Limit_threshold = 200
                    limit_clause = f"LIMIT {Limit_threshold}"
                elif Threshold == "last 500":
                    Limit_threshold = 500
                    limit_clause = f"LIMIT {Limit_threshold}"
                elif Threshold == "fetch all":
                    limit_clause = ""
                else:
                    limit_clause = f"LIMIT {Limit_threshold}"

                base_query = f"""
                    SELECT
                        t1.Id,
                        t1.coil_name,
                        t1.coil_produced_date,
                        t2.setpoint
                    FROM {table1} t1
                    LEFT JOIN (
                        SELECT
                            coil_id_forg_key,
                            setpoint
                        FROM (
                            SELECT
                                coil_id_forg_key,
                                setpoint,
                                ROW_NUMBER() OVER (
                                    PARTITION BY coil_id_forg_key
                                    ORDER BY setpoint
                                ) AS rn,
                                COUNT(*) OVER (
                                    PARTITION BY coil_id_forg_key
                                ) AS cnt
                            FROM {table2}
                        ) x
                        WHERE rn = FLOOR((cnt + 1) / 2)
                    ) t2
                    ON t1.Id = t2.coil_id_forg_key
                    ORDER BY t1.coil_produced_date DESC
                    {limit_clause}
                """

                cursor.execute(base_query)
                rows = cursor.fetchall()
                print(rows)

                selected_columns = [
                    "coil_name",
                    "setpoint",
                    "coil_produced_date"
                ]

                if not rows:
                    payload = build_payload_string(selected_columns, [])
                else:
                    rows_converted = convert_rows_to_strings(rows)
                    payload = build_payload_string(selected_columns, rows_converted)

                length_prefix = f"{len(payload):010}".encode("utf-8")
                client_conn.sendall(length_prefix + payload)

            elif report_type == "FetchCoilInfofromcoilName":
                print("Fetch coil info triggered")

                coil_name_filter = json_data.get("coil_name", "").strip().lower()
                print("Coil Name:", coil_name_filter)

                index_check_sql =f"""
                SELECT COUNT(*)
                FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = '{table1}'
                  AND INDEX_NAME = 'idx_coil_name'
                """
                cursor.execute(index_check_sql)
                index_exists = cursor.fetchone()[0]

                if index_exists == 0:
                    print("Creating index idx_coil_name...")
                    cursor.execute(
                        f"""CREATE INDEX idx_coil_name ON {table1} (coil_name)"""
                    )
                    db_conn.commit()
                else:
                    print("Index already exists")

                where_clause = ""
                params = []

                if coil_name_filter:
                    where_clause = "WHERE t1.coil_name = ?"
                    params.append(coil_name_filter)

                base_query = f"""
                    SELECT
                        t1.Id,
                        t1.coil_name,
                        t1.coil_produced_date,
                        t2.setpoint
                    FROM {table1} t1
                    LEFT JOIN (
                        SELECT
                            coil_id_forg_key,
                            setpoint
                        FROM (
                            SELECT
                                coil_id_forg_key,
                                setpoint,
                                ROW_NUMBER() OVER (
                                    PARTITION BY coil_id_forg_key
                                    ORDER BY setpoint
                                ) AS rn,
                                COUNT(*) OVER (
                                    PARTITION BY coil_id_forg_key
                                ) AS cnt
                            FROM {table2}
                        ) x
                        WHERE rn = FLOOR((cnt + 1) / 2)
                    ) t2
                    ON t1.Id = t2.coil_id_forg_key
                    {where_clause}
                    ORDER BY t1.coil_produced_date DESC
                """
                #print(base_query)
                cursor.execute(base_query, params)
                rows = cursor.fetchall()
                print(rows)

                selected_columns = [
                    "Id",
                    "coil_name",
                    "coil_produced_date",
                    "setpoint"
                ]

                if not rows:
                    payload = build_payload_string(selected_columns, [])
                else:
                    rows_converted = convert_rows_to_strings(rows)
                    payload = build_payload_string(selected_columns, rows_converted)

                length_prefix = f"{len(payload):010}".encode("utf-8")
                client_conn.sendall(length_prefix + payload)



                    
                
                    
                                           
                    

                    
                        

                

                
                
                
            
                
                
               

            else:
                # unknown report type: reply empty payload
                payload = b""
                client_conn.sendall(f"{len(payload):010}".encode('utf-8') + payload)

            # commit any changes and release connection
            try:
                db_conn.commit()
            except Exception:
                try:
                    db_conn.rollback()
                except:
                    pass

        except Exception as db_e:
            print(f"DB handler error: {db_e}")
            
            logging.warning(f"DB handler error: {db_e}")
            try:
                db_conn.rollback()
            except:
                pass
            
            
        finally:
            try:
                cursor.close()
            except:
                pass
            #release_connection_to_pool(db_conn)

    except Exception as e:
        print(f"Client handling error: {e}")
    finally:
        try:
            client_conn.close()
        except:
            pass
        print(f"[{datetime.now().isoformat()}] Disconnected: {client_addr}")

def main():
    print(f"[{datetime.now().isoformat()}] DataBase fetch server started ")
    

    # start listening socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((HOST, PORT))
        server_socket.listen(50)
        print(f"✅ server listening on {HOST}:{PORT}")
              

        try:
            while True:
                try:
                    client_conn, client_addr = server_socket.accept()
                except KeyboardInterrupt:
                    break
                except Exception as e:
                    print(f"Accept error: {e}")
                    
                    continue
                
                threading.Thread(target=handle_client, args=(client_conn, client_addr), daemon=True).start()

        finally:
            print("Shutting down server...")
            

if __name__ == "__main__":
    main()

