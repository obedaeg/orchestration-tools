"""
Example DAG demonstrating branching and conditional logic in Airflow.

This DAG shows:
- Branching with @task.branch decorator (Airflow 3.0 syntax)
- Conditional task execution
- Multiple execution paths
- Task groups for organization
- Advanced trigger rules
"""

from datetime import datetime, timedelta
from airflow.decorators import dag, task, task_group
import random


@dag(
    dag_id='example_branching_workflow',
    description='DAG demonstrating branching and conditional execution',
    schedule='0 */6 * * *',  # Every 6 hours
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'branching', 'conditional', 'airflow3'],
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=3),
    },
    doc_md=__doc__,
)
def example_branching_workflow():
    """
    Example DAG with branching logic based on conditions.
    """

    @task()
    def fetch_data():
        """
        Fetch data and return a random metric value.
        """
        metric_value = random.randint(1, 100)
        print(f"Fetched metric value: {metric_value}")
        return metric_value

    @task.branch()
    def evaluate_metric(value: int):
        """
        Branch task: Decides which path to take based on the metric value.
        Returns the task_id(s) to execute next.
        """
        print(f"Evaluating metric value: {value}")

        if value < 30:
            print("Low value detected - triggering alert path")
            return 'low_value_tasks.send_alert'
        elif value < 70:
            print("Normal value - proceeding with normal processing")
            return 'normal_value_tasks.process_data'
        else:
            print("High value detected - triggering celebration path")
            return 'high_value_tasks.celebrate'

    @task_group(group_id='low_value_tasks')
    def low_value_tasks():
        """Task group for handling low metric values."""

        @task()
        def send_alert():
            print("ALERT: Metric value is too low!")
            print("Sending notification to operations team...")
            return "alert_sent"

        @task()
        def create_ticket():
            print("Creating support ticket for investigation...")
            return "ticket_created"

        alert_result = send_alert()
        create_ticket()
        return alert_result

    @task_group(group_id='normal_value_tasks')
    def normal_value_tasks():
        """Task group for handling normal metric values."""

        @task()
        def process_data():
            print("Processing data with normal priority...")
            return "data_processed"

        @task()
        def update_dashboard():
            print("Updating dashboard with latest metrics...")
            return "dashboard_updated"

        process_result = process_data()
        update_dashboard()
        return process_result

    @task_group(group_id='high_value_tasks')
    def high_value_tasks():
        """Task group for handling high metric values."""

        @task()
        def celebrate():
            print("Excellent performance! Metric exceeded expectations!")
            return "celebration_time"

        @task()
        def send_success_report():
            print("Sending success report to management...")
            return "report_sent"

        @task()
        def update_leaderboard():
            print("Updating performance leaderboard...")
            return "leaderboard_updated"

        celebrate_result = celebrate()
        send_success_report()
        update_leaderboard()
        return celebrate_result

    @task(trigger_rule='none_failed_min_one_success')
    def finalize_workflow():
        """
        Final task that runs after any branch completes.
        Uses 'none_failed_min_one_success' trigger rule to run after branching.
        """
        print("Workflow completed successfully!")
        print("Cleaning up resources and finalizing...")
        return "workflow_complete"

    # Define the workflow
    metric = fetch_data()
    branch_result = evaluate_metric(metric)

    # Create task groups
    low_path = low_value_tasks()
    normal_path = normal_value_tasks()
    high_path = high_value_tasks()

    # Set dependencies
    branch_result >> [low_path, normal_path, high_path]
    [low_path, normal_path, high_path] >> finalize_workflow()


# Instantiate the DAG (happens automatically with the decorator)
example_branching_workflow()
