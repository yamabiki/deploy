import azure.functions as func
import logging
import json
import uuid
from datetime import datetime

app = func.FunctionApp()

@app.route(route="ingest", auth_level=func.AuthLevel.ANONYMOUS, methods=["POST"])
@app.service_bus_queue_output(arg_name="msg", 
                              connection="ServiceBusConnection", 
                              queue_name="iot-queue")
def ingest_sensor_data(req: func.HttpRequest, msg: func.Out[str]) -> func.HttpResponse:
    try:
        req_body = req.get_json()
        
        if 'sensor_type' not in req_body or 'value' not in req_body:
            return func.HttpResponse("Invalid payload", status_code=400)

        message_string = json.dumps(req_body)
        msg.set(message_string)

        return func.HttpResponse("Data queued", status_code=200)
    except ValueError:
        return func.HttpResponse("Invalid JSON", status_code=400)

@app.service_bus_queue_trigger(arg_name="msg", 
                               queue_name="iot-queue", 
                               connection="ServiceBusConnection")
@app.cosmos_db_output(arg_name="outputDocument", 
                      database_name="IotDB", 
                      container_name="SensorData", 
                      connection="CosmosDbConnection")
def process_sensor_data(msg: func.ServiceBusMessage, outputDocument: func.Out[func.Document]):
    message_body = msg.get_body().decode("utf-8")
    logging.info(f"Processing message: {message_body}")
    
    try:
        data = json.loads(message_body)
        
        if 'id' not in data:
            data['id'] = str(uuid.uuid4())
            
        data['processed_at'] = datetime.utcnow().isoformat() + "Z"

        if data['sensor_type'] == 'temperature' and data['value'] > 100:
             raise Exception("Temperature too high - possible sensor error")

        # Збереження в Cosmos DB
        outputDocument.set(func.Document.from_json(json.dumps(data)))

    except json.JSONDecodeError:
        logging.error("Failed to decode JSON. Moving to DLQ logic implicitly by raising error.")
        raise 

@app.route(route="history", auth_level=func.AuthLevel.ANONYMOUS, methods=["GET"])
@app.cosmos_db_input(arg_name="documents", 
                     database_name="IotDB", 
                     container_name="SensorData", 
                     sql_query="SELECT * FROM c ORDER BY c.timestamp DESC OFFSET 0 LIMIT 20",
                     connection="CosmosDbConnection")
def get_history(req: func.HttpRequest, documents: func.DocumentList) -> func.HttpResponse:
    sensor_type = req.params.get('type')
    result = []
    for doc in documents:
        doc_json = json.loads(doc.to_json())
        if sensor_type:
            if doc_json.get('sensor_type') == sensor_type:
                result.append(doc_json)
        else:
            result.append(doc_json)

    return func.HttpResponse(
        json.dumps(result),
        mimetype="application/json",
        status_code=200
    )