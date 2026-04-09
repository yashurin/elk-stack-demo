# ELK Stack Microservices Demo

This demo application showcases how to integrate a message-driven microservice architecture with the ELK stack (Elasticsearch, Logstash, Kibana) for centralized logging and observability.

## Architecture Structure

1. **Producer Service**: A Python script that connects to RabbitMQ and publishes a "heartbeat" JSON message every 5 seconds. This payload includes a timestamp, a random status (`INFO`, `WARN`, `ERROR`), and a unique message ID.
2. **Message Broker (RabbitMQ)**: Routes and buffers messages sent from the Producer to the Consumer.
3. **Consumer Service**: A Python script that listens to RabbitMQ. It parses incoming messages and leverages `python-logstash` to send parsed, structured JSON logs via TCP directly into Logstash on port `5044`. If the payload status is `ERROR`, it simulates a real-world error and logs an exception stack trace.
4. **Logstash**: Listens for inbound JSON logs from the Consumer on port `5044` and injects them directly into Elasticsearch under the index prefix `microservices-demo-YYYY.MM.DD`.
5. **Elasticsearch & Kibana (v8.12.2)**: Elasticsearch serves as the core data storage and search engine for our logs, while Kibana provides a rich UI dashboard to run queries and visualize the flow of logs. Security features are disabled by default (`xpack.security.enabled=false`) to streamline local development.

## Running the Application

Ensure you have Docker and Docker Compose installed.

To spin up the entire architecture, from the terminal project root, run:
```bash
docker compose up -d --build
```
This will start Elasticsearch, Logstash, Kibana, RabbitMQ, and the custom Producer/Consumer python containers.

*Wait up to 1-2 minutes for Elasticsearch and Kibana to fully boot.*

## Viewing Logs in Kibana

Once all services are running and healthy, follow these steps to explore your application logs:

1. **Access Kibana UI**: 
   Navigate to [http://localhost:5601](http://localhost:5601) in your browser.
2. **Create a Data View**:
   - In the Kibana sidebar menu, navigate to **Stack Management** (under *Management* at the bottom).
   - Click on **Data Views** (under the Kibana section) and click **Create data view**.
   - Under **Name** and **Index pattern**, type `microservices-demo-*`. You should see successful index matches on the right side indicating logs are successfully flowing into Elasticsearch.
   - Click **Save data view to Kibana**.
3. **Discover Logs**:
   - Navigate back to the main menu and go to **Discover** (under the *Analytics* folder icon).
   - Change your selected Data View in the top-left dropdown to your newly created `microservices-demo-*`.
   - You should now see an incoming stream of structured JSON logs originating from the consumer app! 
   - Expand any log entry to see properties parsed from RabbitMQ such as `rabbitmq_data.status`, `rabbitmq_data.message_id`, and `service`. 
   - For simulated `ERROR` messages, log entries will include an attached stack trace simulating real-world debugging conditions.

## Teardown

To shut down all the containers, remove the attached volumes, and clean up networks, run:
```bash
docker compose down -v
```
