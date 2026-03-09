# from decimal import Decimal
# import decimal
# import socket
# import json
# import pyodbc
# import time
# from datetime import datetime

# # Load configuration from appsettings.json
# with open("appsettings.json", "r") as config_file:
#     config = json.load(config_file)

# # Global Variables
# HOST = '0.0.0.0'
# PORT = config["Server"]["Port"]
# DSN = config["Database"]["DSN"]

# # Start TCP Server
# with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
#     server_socket.bind((HOST, PORT))
#     server_socket.listen()
#     print(f"✅ Server listening on {HOST}:{PORT}")

#     while True:
#         time.sleep(0.3)
#         client_conn, client_addr = server_socket.accept()

#         with client_conn:
#             print(f"\n🔗 Connected by {client_addr}")

#             try:
#                 data = client_conn.recv(1024)

#                 if not data:
#                     continue  # Corrected `Continue` to `continue`

#                 now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
#                 print(f"[{now}] Client said: {data.decode('utf-8')}")

#                 try:
#                     json_data = json.loads(data)
#                     table1 = json_data.get("Table1", "")
#                     table2 = json_data.get("Table2", "")
#                     report_date = json_data.get("ReportDate", "")
#                     shift_no = json_data.get("Shift_no", "")
#                     report_type = json_data.get("ReportType", "")
                    

#                     print(f"📋 Table1: {table1}")
#                     print(f"📋 Table2: {table2}")
#                     print(f"📅 Report Date: {report_date}")
#                     print(f"🕒 Shift: {shift_no}")

#                     print("✅ JSON is valid.")

#                     # Try connecting to the database
#                     try:
#                         db_conn = pyodbc.connect(f"DSN={DSN}")
#                         cursor = db_conn.cursor()
                        
#                         if report_type == "Regular": 
#                             # Sample query — replace with your own logic
#                             print("Regular Report Trigrred")
#                             query = f"""
#                                     SELECT id FROM {table1}
#                                     WHERE DATE(coil_produced_date) = ?
#                                     AND shift_no = ?
#                                     """
#                             cursor.execute(query, (report_date, shift_no))
#                             results = cursor.fetchall()
                            
#                             #response_data = [{"id": row.id, "coil_name": row.coil_name} for row in results]
#                             forg_key_ids = [str(row[0]) for row in results]
#                             if forg_key_ids and len(forg_key_ids) > 0:
#                                 #columns = [col[0] for col in cursor.description]
#                                 for row in forg_key_ids:
#                                     #record = dict(zip(columns, row))
#                                     print(f"\nData for forg_key_id={row}:")
                                    
#                                     # Run a dummy SELECT query
#                                 cursor.execute(f"SELECT * FROM {table2} LIMIT 1")
                                
#                                 # Extract column names
#                                 columns = [column[0] for column in cursor.description]
#                                 # Create a comma-separated string for query
#                                 #, 'Created_At'
#                                 print("Column names:", columns)
#                                  # Remove unwanted columns
#                                 excluded_columns = {'Id_Primary', 'coil_id_Forg_key', 'Shift_No'}
#                                 selected_columns = [col for col in columns if col not in excluded_columns]
#                                 columns_str = ", ".join(selected_columns)
#                                 print(columns_str)
#                                 id_str = "," . join(forg_key_ids)
                                
                                
#                                 # Prepare query
#                                 query = f"""
#                                          SELECT {columns_str}
#                                          FROM {table2}
#                                          WHERE coil_id_Forg_key IN ({id_str})
#                                 """
#                                 print(query)
#                                 cursor.execute(query)
#                                 rows = cursor.fetchall()
#                                 print(rows[0])
#                                 length = len(rows)
#                                 print(length)
                                
#                                 def convert_row_bytes_to_str(row):
#                                     return tuple(
#                                       val.decode('utf-8') if isinstance(val, bytes) else str(val)
#                                       for val in row
#                                     )
                                    
#                                     # return [[val.decode('utf-8') if isinstance(val, bytes) else str(val) for val in row] for row in rows]
                                
                                

#                                 rows_converted = [convert_row_bytes_to_str(row) for row in rows]
                                
#                                 # Add headers as the first row
#                                 rows_with_header = [selected_columns] + rows_converted

                               
                                
#                                 # ✅ Convert all values to strings and join with commas and newlines
#                                 rows_as_string = '\n'.join([','.join(map(str, row)) for row in rows_with_header])

                                
                                
#                                 payload = rows_as_string.encode('utf-8')
#                                 length_prefix = f"{len(payload):010}".encode('utf-8')  # 10-digit header
#                                 client_conn.sendall(length_prefix + payload)
                                
#                             else:
#                                     print(f"No data found ")
#                                     # Get column names from table2
#                                     cursor.execute(f"SELECT * FROM {table2} LIMIT 1")
#                                     columns = [column[0] for column in cursor.description]
#                                     #, 'Created_At'
#                                     # Remove unwanted columns
#                                     excluded_columns = {'Id_Primary', 'coil_id_Forg_key', 'Shift_No', 'opreator  Name'}
#                                     selected_columns = [col for col in columns if col not in excluded_columns]
#                                     columns_str = ", ".join(selected_columns)

#                                     # ✅ Direct query on table2 using ReportDate and Shift_no
#                                     print("📥 Fetching data directly from table2 based on ReportDate and Shift_no")
                                    
#                                     query = f"""
#                                             SELECT {columns_str}
#                                             FROM {table2}
#                                             WHERE DATE(Created_At) = ?
#                                             AND shift_no = ?
                                            
#                                             """


#                                     cursor.execute(query, (report_date, shift_no))
#                                     rows = cursor.fetchall()
#                                     print(rows[0])
#                                     length = len(rows)
#                                     print(length)
                                    
#                                     def convert_row_bytes_to_str(row):
#                                              return tuple(
#                                                  val.decode('utf-8') if isinstance(val, bytes) else str(val)
#                                                  for val in row
#                                     )
                                
                                     

#                                     rows_converted = [convert_row_bytes_to_str(row) for row in rows]
                                
#                                     # Add headers as the first row
#                                     rows_with_header = [selected_columns] + rows_converted

                               
                                
#                                     # ✅ Convert all values to strings and join with commas and newlines
#                                     rows_as_string = '\n'.join([','.join(map(str, row)) for row in rows_with_header])
#                                     print(rows_as_string)
#                                     print(len(rows_as_string))

                                
                                
#                                     payload = rows_as_string.encode('utf-8')
#                                     length_prefix = f"{len(payload):010}".encode('utf-8')  # 10-digit header
#                                     client_conn.sendall(length_prefix + payload)
                        
#                         elif report_type == "Custom":

#                              print("Custom Report Trigrred")
#                              report_date2 = json_data.get("ReportDate2", "")
#                              print(f"Report date 2 :: {report_date2}")
#                              CustomReportType = json_data.get("CustomReportType", "")
#                              print(f"Type :: {CustomReportType}")
#                              ZeroNeglect = json_data.get("Zero neglect", "F")
#                              print(f"ignore zero :: {ZeroNeglect}")
#                              trend_point = json_data.get("TrendPoint", "0")
#                              print(f" trend point:: {trend_point}")
                             
#                              if CustomReportType == "Trend":
                                 
#                                  print("📈 Trend Report Mode")
#                                  cursor.execute(f"SELECT * FROM {table2} LIMIT 1")
#                                  float_columns = [col[0] for col in cursor.description if col[1] in (float, decimal.Decimal)]
                                 
#                                  if ZeroNeglect == "T":
#                                      avg_expr = [
#                                           f"ROUND(AVG(CASE WHEN CAST({col} AS FLOAT) != 0 THEN CAST({col} AS FLOAT) END), 3) AS averaged_{col}"
#                                           for col in float_columns
#                                          ] 
                                
#                                  else:
#                                       avg_expr = [
#                                             f"ROUND(AVG({col}), 3) AS averaged_{col}"
#                                             for col in float_columns
#                                          ]

#                                  avg_sql = ",\n".join(avg_expr)
#                                  print(avg_sql)
                                 
#                                  query = f"""
#                                  WITH ranked_data AS (
#                                       SELECT {', '.join(float_columns)}, Created_At,
#                                              ROW_NUMBER() OVER (ORDER BY Created_At) as row_num,
#                                              COUNT(*) OVER () as total_rows
#                                       FROM {table2}
#                                       WHERE Created_At BETWEEN ? AND ?
#                                  ),
#                                  grouped_data AS (
#                                         SELECT 
#                                              FLOOR((row_num - 1) / NULLIF((total_rows / {trend_point}), 0)) as intervalm,
#                                              {', '.join(float_columns)}, Created_At
#                                         FROM ranked_data
#                                  )
#                                  SELECT
#                                       {avg_sql},
#                                       MAX(Created_At) AS max_timestamp
#                                  FROM grouped_data
#                                  GROUP BY intervalm
#                                  ORDER BY intervalm
#                                  """
                                 

#                                  print(query)
#                                  cursor.execute(query, (report_date, report_date2))
#                                  rows = cursor.fetchall()
#                                  columns = [col[0] for col in cursor.description]
#                                  def convert(row): return tuple(val.decode('utf-8') if isinstance(val, bytes) else str(val) for val in row)
#                                  rows_converted = [convert(row) for row in rows]
#                                  rows_with_header = [columns] + rows_converted
#                                  rows_as_string = '\n'.join([','.join(map(str, row)) for row in rows_with_header])
#                                  payload = rows_as_string.encode('utf-8')
#                                  length_prefix = f"{len(payload):010}".encode('utf-8')
#                                  client_conn.sendall(length_prefix + payload)
                                 

#                              elif CustomReportType == "GenrateReport":
#                                  print("Custom Genrate report Trigrred") 
#                                  # Get float/decimal columns from the table
#                                  cursor.execute(f"SELECT * FROM {table2} LIMIT 1")
#                                  float_columns = [col[0] for col in cursor.description if col[1] in (float, decimal.Decimal)]
#                                  all_columns = [col[0] for col in cursor.description]
#                                  excluded_cols = {'Id_Primary', 'Created_At', 'coil_id_Forg_key', 'Shift_No'}
#                                  selected_cols = [col for col in all_columns if col not in excluded_cols]
#                                  print(float_columns)
#                                  print(f"  columns name --- {selected_cols}")
#                                  # Float columns for averaging
#                                  float_columns = [col[0] for col in cursor.description if col[1] in (float, decimal.Decimal)]
#                                  avg_expr = [f"ROUND(AVG({col}), 3) AS averaged_{col}" for col in float_columns]
#                                  avg_sql = ",\n".join(avg_expr)
#                                  print(avg_sql)
                                 

#                                  # Generate sampled expressions
#                                  sample_sql = ",\n    ".join([
#                                         f"MAX(CASE WHEN row_num % 10 = 1 THEN {col} END) AS sample_{col}"
#                                         for col in selected_cols + ['Shift_No', 'Created_At']
#                                  ]) 
                                 
#                                  # 5. Final SELECT clause: coil_id, sample_..., avg_...
#                                  select_clause = (
#                                      "a.coil_id_Forg_key,\n  " +
#                                      ",\n  ".join([f"s.sample_{col}" for col in selected_cols]) +
#                                      (",\n  " + ",\n  ".join([f"a.averaged_{col}" for col in selected_cols if col in float_columns]) if avg_expr else "")
#                                      +
#                                      ",\n  s.sample_Shift_No,\n  s.sample_Created_At"
#                                  )
                                 
#                                  print(sample_sql)

#                                  # Final SQL
#                                  query = f"""
#                                          WITH ranked_data AS (
#                                          SELECT coil_id_Forg_key,  Shift_No, Created_At,{', '.join(selected_cols)}, 
#                                          ROW_NUMBER() OVER (PARTITION BY coil_id_Forg_key ORDER BY Created_At) as row_num,
#                                          FLOOR((ROW_NUMBER() OVER (PARTITION BY coil_id_Forg_key ORDER BY Created_At) - 1) / 10) AS group_num                                         
#                                          FROM {table2}
#                                          WHERE Created_At BETWEEN ? AND ?
#                                          ),
#                                          averaged_data AS (
#                                          SELECT coil_id_Forg_key,group_num,
#                                          {avg_sql}
#                                          FROM ranked_data
#                                          GROUP BY coil_id_Forg_key, group_num
#                                          ),
#                                          sampled_data AS (
#                                          SELECT coil_id_Forg_key,group_num,
#                                              {sample_sql}
#                                              FROM ranked_data
#                                              GROUP BY coil_id_Forg_key, group_num
#                                           )
#                                          SELECT 
#                                                s.coil_id_Forg_key,
#                                                s.sample_Date,
#                                                s.sample_Time,
#                                                s.sample_Direction,
#                                                s.sample_LoadStatus,
#                                                s.sample_CoilName,
#                                                a.averaged_Linespeed,
#                                                s.sample_Setpoint,
#                                                a.averaged_ActualThickness,
#                                                s.sample_OpName,
#                                                s.sample_Width,
#                                                s.sample_Alloy,
#                                                a.averaged_OpsThickness,
#                                                a.averaged_TopIMRPos,
#                                                a.averaged_BottomIMRPos,
#                                                a.averaged_BendForce,
#                                                a.averaged_SheerForce,
#                                                s.sample_Shift_No,
#                                                s.sample_Created_At
#                                                FROM averaged_data a
#                                                JOIN sampled_data s
#                                                ON a.coil_id_Forg_key = s.coil_id_Forg_key AND a.group_num = s.group_num
#                                                ORDER BY a.coil_id_Forg_key, a.group_num;
#                                          """
                                 
#                                  print(query)
#                                  cursor.execute(query, (report_date, report_date2))
#                                  rows = cursor.fetchall()

#                                  columns = [col[0] for col in cursor.description]

#                                  def convert(row): return tuple(val.decode('utf-8') if isinstance(val, bytes) else str(val) for val in row)
#                                  rows_converted = [convert(row) for row in rows]
#                                  rows_with_header = [columns] + rows_converted
#                                  rows_as_string = '\n'.join([','.join(map(str, row)) for row in rows_with_header])
#                                  print(rows_as_string)
#                                  payload = rows_as_string.encode('utf-8')
#                                  length_prefix = f"{len(payload):010}".encode('utf-8')
#                                  client_conn.sendall(length_prefix + payload)
                                 




                                  
                                    
                                 


 
                                  
                             
                             
                             
                             
                             
                             
                             
#                         else:
#                              # cursor.close()
#                              # db_conn.close()
#                              pass

#                         cursor.close()
#                         db_conn.close()

#                     except pyodbc.Error as db_err:
#                         error_msg = f"  DB Error: {str(db_err)}"
#                         print(error_msg)
#                         #client_conn.sendall(error_msg.encode('utf-8'))

#                 except json.JSONDecodeError:
#                     error_msg = " Invalid JSON received."
#                     print(error_msg)
#                     #client_conn.sendall(error_msg.encode('utf-8'))

#                 except Exception as parse_err:
#                     print(f" Unexpected error while parsing JSON: {parse_err}")
#                     #client_conn.sendall(str(parse_err).encode('utf-8'))

#             except Exception as e:
#                 print(f" Error receiving or handling data: {e}")