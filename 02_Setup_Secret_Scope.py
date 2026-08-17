# Databricks notebook source
# Secret scope name (will be created if not exists)
secret_scope_name = "finguard-scope"

# COMMAND ----------

# Python cell in the same workspace notebook
ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()

api_url = ctx.apiUrl().getOrElse(None)
api_token = ctx.apiToken().getOrElse(None)
# Never print(api_token) — this would leak the PAT into notebook output/history

import requests
import json
import os

# ----------------------------------------
# Configuration
# ----------------------------------------
DATABRICKS_INSTANCE = api_url
DATABRICKS_TOKEN = api_token

scope_name = secret_scope_name
backend_type = "DATABRICKS"

# COMMAND ----------

url = f"{DATABRICKS_INSTANCE}/api/2.0/secrets/scopes/create"
headers = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type": "application/json"
}
payload = {"scope": scope_name}

response = requests.post(url, headers=headers, data=json.dumps(payload))

if response.status_code == 200:
    print(f"Secret scope '{scope_name}' created successfully.")
else:
    print("Failed to create secret scope.")
    print("Status Code:", response.status_code)

# COMMAND ----------

# Kafka connection details — pull from environment variables, never hardcode
kafka_bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
kafka_api_key = os.environ["KAFKA_API_KEY"]
kafka_api_secret = os.environ["KAFKA_API_SECRET"]
kafka_topic = os.environ["KAFKA_TOPIC"]

kafka_connection_details = json.dumps({
    "bootstrap_servers": kafka_bootstrap_servers,
    "topic": kafka_topic,
    "api_key": kafka_api_key,
    "api_secret": kafka_api_secret
})

# COMMAND ----------

secret_key = 'kafka_connection_details'
secret_value = kafka_connection_details

url = f"{DATABRICKS_INSTANCE}/api/2.0/secrets/put"
headers = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type": "application/json"
}
payload = {"scope": secret_scope_name, "key": secret_key, "string_value": secret_value}

response = requests.post(url, headers=headers, data=json.dumps(payload))

if response.status_code == 200:
    print(f"Secret '{secret_key}' created successfully in scope '{secret_scope_name}'.")
else:
    print("Failed to create secret.")

# COMMAND ----------

# Verify secret retrieval
try:
    retrieved_json = dbutils.secrets.get(scope=secret_scope_name, key='kafka_connection_details')
    print("Secret retrieved successfully.")
except Exception as e:
    print("Secret verification failed:", str(e))

# COMMAND ----------

# Gmail app password — pull from environment variable, never hardcode
secret_key = 'gmail_api_key'
secret_value = os.environ["GMAIL_APP_PASSWORD"]

url = f"{DATABRICKS_INSTANCE}/api/2.0/secrets/put"
headers = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type": "application/json"
}
payload = {"scope": secret_scope_name, "key": secret_key, "string_value": secret_value}

response = requests.post(url, headers=headers, data=json.dumps(payload))

if response.status_code == 200:
    print(f"Secret '{secret_key}' created successfully in scope '{secret_scope_name}'.")
else:
    print("Failed to create secret.")
