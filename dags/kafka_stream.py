import json
import logging
import uuid

import requests
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from kafka import KafkaProducer


def get_data():
    res = requests.get("https://randomuser.me/api/")
    res = res.json()
    user_info = res['results'][0]
    return user_info

def format_data(user_info):
    data = dict()
    data['user_id'] = str(uuid.uuid4())
    data['first_name'] = user_info['name']['first']
    data['last_name'] = user_info['name']['last']
    data['gender'] = user_info['gender']
    data['address'] = (f"{user_info['location']['street']['number']} {user_info['location']['street']['name']}"
                       f", {user_info['location']['city']}, {user_info['location']['state']}, "
                       f"{user_info['location']['country']}")
    data['postcode'] = user_info['location']['postcode']
    data['email'] = user_info['email']
    data['username'] = user_info['login']['username']
    data['dob'] = user_info['dob']['date']
    data['phone'] = user_info['phone']
    data['registered_date'] = user_info['registered']['date']
    data['picture'] = user_info['picture']['medium']
    return data

def stream_data():
    import time
    # create a producer (serializes python json objects)
    producer = KafkaProducer(
        bootstrap_servers='broker:29092',
        max_block_ms=5000,
        value_serializer=lambda v:json.dumps(v).encode('utf-8')
    )

    curr_time = time.time()
    while time.time() - curr_time < 60: # for 60 seconds
        try:
            logging.info("fetching data from API : started")
            user_raw_data = get_data()
            logging.info("fetching data from API : completed")

            logging.info("formatting the user data : started")
            user_formatted_data = format_data(user_raw_data)
            logging.info("formatting the user data : completed")

            # sending the serialized data to the broker
            logging.info("Sending data to broker : started")
            producer.send(
                'users_created',
                value=user_formatted_data
            )
            logging.info("Sending data to broker : completed")

        except Exception as e:
            logging.error(f"An error occured {e}")
            continue
    # print(json.dumps(user_formatted_data,indent=3))


dag = DAG(
    dag_id = "user_automation",
    default_args = {
        "owner" : "Sachin Singh",
        "start_date" : datetime(2025,8,2)
    },
    schedule_interval = "@daily",
)

start = PythonOperator(
    task_id="start",
    python_callable=lambda : print("Job Started!"),
    dag=dag
)

streaming_task = PythonOperator(
    task_id = 'stream_data_from_api',
    python_callable = stream_data,
    dag = dag
)

end = PythonOperator(
    task_id = "end",
    python_callable = lambda :print("Job Completed Successfully"),
    dag = dag
)

start >> streaming_task >> end


