import azure.functions as func
import logging
import json
import urllib
from datetime import datetime
import os
from requests.auth import HTTPBasicAuth
import urllib.request
import requests
from azure.storage.queue import QueueServiceClient
import base64
import pyodbc 
from azure.identity import ManagedIdentityCredential
from azure.core.exceptions import ClientAuthenticationError
from azure import identity
import struct
from azure.storage.queue import QueueClient

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)

API_USERNAME=os.getenv("API_USERNAME")
API_SECRET =os.getenv("API_SECRET") 
TOKEN_URL = os.getenv("TOKEN_URL")        
BASE_API_URL = os.getenv("BASE_API_URL")
PAGE_LIMIT = os.getenv("PAGE_LIMIT")
DB_HOST=os.getenv('DB_HOST')
DB_NAME=os.getenv('DB_NAME')
QUEUE_STORAGE_CONN = os.getenv('AzureWebJobsStorage')
QUEUE_NAME=os.getenv('QUEUE_NAME') 


def get_connection():
    # Azure SQL Database details
    #server =  'az-eus-dw-qa01.ff675253229e.database.windows.net' # Example: 'yourserver.database.windows.net'
    #database = 'CBS-NORTHSTAR-STAGE'  # Example: 'yourdatabase'

    try:    
        # Connection string using the token for authentication
        conn_str = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={DB_HOST};DATABASE={DB_NAME};"

        # Setup pyodbc to use the token for authentication
        logging.info(f"Open Connection")
        logging.info(f"{conn_str}")        
        azure_credential = identity.DefaultAzureCredential()
        token_bytes = azure_credential.get_token('https://database.windows.net/').token.encode('utf-16-le')
        token_struct = struct.pack(f'<I{len(token_bytes)}s', len(token_bytes), token_bytes)
        SQL_COPT_SS_ACCESS_TOKEN = 1256  # This connection option is defined by microsoft in msodbcsql.h
        conn = pyodbc.connect(conn_str, attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct})
        logging.info(f"Connection Successful")
        return conn
    except ClientAuthenticationError as e:
        logging.info(f"Failed to authenticate: {e}")
        raise

def execute_query():
    try:
        # Get connection to SQL Server using Managed Identity
        conn = get_connection()
        cursor = conn.cursor()
        logging.info(f"Execute Query")      
        # Insert a dummy row
        cursor.execute("select Max(TaskId) as TaskNo from dbo.[Task]")
        # Fetch all rows (even though this query only returns one)
        rows = cursor.fetchall()
        # Dump all rows
        for row in rows:
            logging.info(row)

        logging.info(f"Execute Query Done")      
        conn.commit()        
        
        # Close the cursor and connection
        cursor.close()
        conn.close()
        return True
    
    except Exception as e:
        logging.info(f"Error occurred: {e}")
        if conn:
            conn.close()
        return False

# Function to insert data into the temp table
def insert_api_data(api_rid, api_type, api_response, api_payload, api_status,api_starttime,api_endtime,recordcount,api_message):
    try:
        # Get connection to SQL Server using Managed Identity
        conn = get_connection()
        cursor = conn.cursor()
        logging.info(f"Execute Query")      
        cursor.execute("INSERT INTO Hostess..stg_opentable_apidata(api_rid, api_type, api_response, api_payload, api_status,api_starttime,api_endtime,recordcount,api_message) values(?,?,?,?,?,?,?,?,?)", api_rid, api_type, api_response, api_payload, api_status,api_starttime,api_endtime, recordcount, api_message)
        logging.info(f"Execute Query Done")      
        conn.commit()                
        # Close the cursor and connection
        cursor.close()
        conn.close()
    
    except Exception as e:
        logging.info(f"Error occurred: {e}")
        if conn:
            conn.close()


def fetch_token():
    
    headers = {
        "Content-Type": "application/json"
    }

    response=requests.get(TOKEN_URL,headers,auth=HTTPBasicAuth(API_USERNAME, API_SECRET))

    if response.status_code == 200:
        logging.info("Successful token call")
    else:
        logging.info("Failed with status:", response.status_code, response.text)
    return response.json()["access_token"]

def fetch_url_data(url, token, data_path, default_pagination=True):
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        'User-Agent': 'Mozilla/5.0'
    }
    original_url = url
    data = []
    raw_data = None
    offset_value = 0
    url = original_url.replace('$OFFSET', str(offset_value))
    while True:
        logging.info(url)
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req) as response:
                if response.status != 200:
                    logging.error(f"Error occurred: {response.status}")
                    break
                # Read and parse the response
                response_text = response.read().decode('utf-8')
                #logging.info("============================")
                #logging.info(response_text)
                #logging.info("============================")
                page_data = json.loads(response_text)
                page_items = page_data.get(data_path,[])
                #logging.info(page_items)
                #logging.info(len(page_items))
                data.extend(page_items)

                # Get the next URL from Link header
                next_url = page_data.get("hasNextPage", None)
                if next_url:
                    if default_pagination == True:
                        url = page_data.get("nextPageUrl",None)
                    else:
                        offset_value = offset_value + 1
                        url = original_url.replace('$OFFSET',str(offset_value))
                else:
                    break

                # Stop if no data or specific stop message
                if not page_data:
                    break

        except Exception as e:
            logging.exception(f"Unexpected error: {e}")
            raise
            break

    if raw_data is None:
        return data
    else:
        return raw_data


def process_api_request(payload):
    try:
       # Extract payload data
        api_rid = payload.get('api_rid',None)
        api_type = payload.get('api_type',None)
        api_payload = payload.get('api_payload',None)

        logging.info(f"Processing Message - RID: {api_rid}, Type: {api_type}, Payload:{api_payload}")
        p_updated_after = api_payload.get("updated_after")
        if api_type=='Guests':
            api_url = f"{BASE_API_URL}/guests?limit={PAGE_LIMIT}&offset=$OFFSET&rid={api_rid}&updated_after={p_updated_after}"

        if api_type=='Reservations':
            p_updated_after = api_payload.get("updated_after", None)
            p_scheduled_time_from = api_payload.get("scheduled_time_from", None)
            p_scheduled_time_to = api_payload.get("scheduled_time_to", None)
            if p_updated_after:
                api_url = f"{BASE_API_URL}/reservations?limit={PAGE_LIMIT}&offset=$OFFSET&rid={api_rid}&updated_after={p_updated_after}"
            if p_scheduled_time_from:
                api_url = f"{BASE_API_URL}/reservations?limit={PAGE_LIMIT}&offset=$OFFSET&rid={api_rid}&&scheduled_time_from={p_scheduled_time_from}&scheduled_time_to={p_scheduled_time_to}"
        
        api_starttime = datetime.now()
        token = fetch_token()
        items = fetch_url_data(api_url, token, "items")
        api_endtime = datetime.now()
        str_api_payload = json.dumps(api_payload)
        str_api_data = json.dumps({})
        str_api_message = None
        recordcount = 0
        if items is not None:
            recordcount = len(items)
            str_api_data = json.dumps(items)
        
        insert_api_data(api_rid, api_type, str_api_data, str_api_payload, 'C',api_starttime,api_endtime, recordcount, str_api_message)
        return True
        
    except Exception as e:
        logging.error(f"Error in process api request: {e}")
        str_api_message = str(e)
        insert_api_data(api_rid, api_type, str_api_data, str_api_payload,'E',api_starttime,api_endtime,str_api_message)
        return False  


def CreateOpenTableQueueMessage(messagelist):
    try:

        logging.info(QUEUE_STORAGE_CONN)
        logging.info(QUEUE_NAME)
        logging.info("Start Queue Init")


        logging.info(QUEUE_STORAGE_CONN)
        logging.info(QUEUE_NAME)

        queue_service = QueueServiceClient.from_connection_string(conn_str=QUEUE_STORAGE_CONN)
        queue_client = queue_service.get_queue_client(queue=QUEUE_NAME)

        #account_url = f"https://saeusqa.queue.core.windows.net"
        #azure_credential = identity.DefaultAzureCredential()
        #queue_client = QueueClient(account_url=account_url, queue_name=QUEUE_NAME, credential=azure_credential)

        logging.info("Before Perform Connectivity Check")

        try:
            exists = queue_client.get_queue_properties()
            if exists:
                logging.info(f"Queue {QUEUE_NAME} exists and is accessible")
            else:
                logging.warning(f"Queue {QUEUE_NAME} does not exist")
        except Exception as e:
            logging.error(f"Queue check failed: {e}")

        logging.info("After Perform Connectivity Check")

        # --- Process Each Row ---
        for row in messagelist:
            api_rid = row.get('api_rid',None)
            api_type = row.get('api_type',None)
            api_payload = row.get('api_payload',None)

            try:
                payload = json.dumps({"api_rid": api_rid, "api_type" : api_type, "api_payload": api_payload})  
                logging.info(payload)
                encoded_payload = base64.b64encode(payload.encode()).decode()  # Base64 encode
                logging.info("Start Add Queue Message")
                queue_client.send_message(encoded_payload)
                logging.info("End Add Queue Message")
                
            except Exception as e:
                logging.info(f"CreateOpenTableQueueMessage Failed : {e}")
                return str(e)

        return "Success" 

    except Exception as e:
        logging.exception(f"Error during Queue Submit Process: {str(e)}")
        return str(e)
    

@app.function_name(name="ExecuteAPI")
@app.route(route="ExecuteAPI")
def ExecuteAPI(req: func.HttpRequest) -> func.HttpResponse:
    try:
        payload = req.get_json()
        # Add logic to verify payoad (TBD)
        ret = process_api_request(payload)
        if ret:
            return func.HttpResponse(f"Success: Process API Request",status_code=200)           
        else:
           return func.HttpResponse(f"Error: Process API Request", status_code=500)
    except Exception as e:
        logging.exception("Error during Http Process API Request")
        return func.HttpResponse(f"Error HTTP Process API Request: {str(e)}", status_code=500)


@app.function_name(name="SubmitQueue")
@app.route(route="SubmitQueue")
def SubmitQueue(req: func.HttpRequest) -> func.HttpResponse:
    try:
        payload = req.get_json()
        # Add logic to verify payoad (TBD)
        ret = CreateOpenTableQueueMessage(payload)

        if ret == "Success":
            return func.HttpResponse(f"Queue Message Submit Success",status_code=200)           
        else:
            return func.HttpResponse(f"Error: HttpSubmitOpenTableMesage - {ret}", status_code=500)

    except Exception as e:
        logging.exception("Error during HttpSubmitOpenTableMesage")
        return func.HttpResponse(f"Error HttpSubmitOpenTableMesage: {str(e)}", status_code=500)
    

@app.function_name(name="ViewQueue")
@app.route(route="ViewQueue")
def list_messages_in_queue(req: func.HttpRequest) -> func.HttpResponse:
    try:
        queue_service = QueueServiceClient.from_connection_string(conn_str=QUEUE_STORAGE_CONN)
        queue_client = queue_service.get_queue_client(queue=QUEUE_NAME)

        # Peek messages (does not remove them from the queue)
        messages = queue_client.peek_messages(max_messages=32)

        result = []
        for msg in messages:
            logging.info(msg)
            result.append({
                "id": msg.id,
                "insertion_time": msg.inserted_on.isoformat() if msg.inserted_on else None,
                "expiration_time": msg.expires_on.isoformat() if msg.expires_on else None,
                "content": msg.get_body().decode('utf-8')
            })

        return func.HttpResponse(
            body=json.dumps(result, indent=2),
            mimetype="application/json",
            status_code=200
        )

    except Exception as e:
        return func.HttpResponse(
            body=json.dumps({"error": f"HttpViewMessage: {str(e)}"}),
            mimetype="application/json",
            status_code=500
        )
    

@app.queue_trigger(
    arg_name="msg", 
    queue_name="opentable-api-queue",
    connection="AzureWebJobsStorage"
)
def ProcessQueue(msg: func.QueueMessage) -> None:
    """
    Azure Function to process queue messages with strict concurrency control.
    Each instance processes exactly 1 message and permanently dequeues it.
    """
    try:
        # Get the message content
        message_content = msg.get_body().decode('utf-8')        
        logging.info(f"Message content: {message_content}")        
        payload = json.loads(message_content)
        logging.info(f"Payload: {payload}")        
        # Process the document
        result = process_api_request(payload)
        logging.info(f"Document Processed Result: {result}")
        
    except Exception as e:
        # Processing errors - log and complete successfully (message will be deleted)
        logging.error(f"Processing error - message will be deleted: {e}")
        # Don't raise - this allows the message to be deleted permanently
        return
