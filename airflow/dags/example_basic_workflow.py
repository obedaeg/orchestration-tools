"""
Example DAG demonstrating basic Airflow capabilities using TaskFlow API.

This DAG shows:
- TaskFlow API with @task decorator (Airflow 3.0 syntax)
- Task dependencies
- XCom data passing between tasks
- Type hints for better code clarity
"""

from datetime import datetime, timedelta
from airflow.decorators import dag, task


@dag(
    dag_id='example_basic_workflow',
    description='A simple tutorial DAG demonstrating basic Airflow capabilities',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'tutorial', 'airflow3'],
    default_args={
        'owner': 'airflow',
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
    },
    doc_md=__doc__,
)
def example_basic_workflow():
    """
    Example DAG using TaskFlow API for a simple ETL workflow.
    """

    @task()
    def extract():
        """
        Extract task: Simulates data extraction from a source.
        Returns sample data as a dictionary.
        """
        data = {
            'user_id': 123,
            'username': 'john_doe',
            'email': 'john@example.com',
            'signup_date': '2024-01-15'
        }
        print(f"Extracted data: {data}")
        return data

    @task()
    def transform(data: dict):
        """
        Transform task: Processes the extracted data.
        Takes the output from extract task as input.
        """
        # Transform the data (example: add computed field)
        data['days_since_signup'] = (datetime.now() - datetime.strptime(data['signup_date'], '%Y-%m-%d')).days
        data['username_upper'] = data['username'].upper()

        print(f"Transformed data: {data}")
        return data

    @task()
    def load(data: dict):
        """
        Load task: Simulates loading data to a destination.
        Takes the output from transform task as input.
        """
        print(f"Loading data to database: {data}")
        print("Data successfully loaded!")
        return True

    @task()
    def send_notification(status: bool):
        """
        Notification task: Sends a notification about the workflow completion.
        """
        if status:
            print("SUCCESS: ETL workflow completed successfully!")
            print("Notification sent to stakeholders.")
        else:
            print("ERROR: ETL workflow failed!")

    # Define task dependencies using TaskFlow API
    extracted_data = extract()
    transformed_data = transform(extracted_data)
    load_status = load(transformed_data)
    send_notification(load_status)


# Instantiate the DAG (happens automatically with the decorator)
example_basic_workflow()
