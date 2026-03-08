'''
This code defines an Airflow DAG that demonstrates scheduling.The DAG consists of several tasks that perform data extraction, transformation, and loading. 
'''

# Import Airflow libraries/SDKs
from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable

# Import Airflow libraries/SDKs
from airflow.sdk import dag, task

# Define the DA using the @dag decorator
@dag(
        dag_id="cron_dag_schedule",
        start_date=datetime(year=2026, month=3, day=4, tz="Europe/London"),
        schedule=CronTriggerTimetable(cron="0 12 * * MON-SUN",timezone="Europe/London"),
        end_date=datetime(year=2026, month=3, day=12, tz="Europe/London"),
        is_paused_upon_creation=False,
        catchup=True
        )

def cron_dag_schedule():

# Define the tasks(1,2,3) using the @task decorator
    @task.python
    def first_task():
        print("This is the first task of the first DAG")

    @task.python
    def second_task():
        print("This is the second task of the first DAG")

    @task
    def third_task():
        print("This is the third task of the first DAG")


# Define the tasks and their dependencies
    first = first_task()
    second = second_task()
    third = third_task()

# Set the task dependencies
    first >> second >> third

# Instantiate or register the DAG using the DAG ID defined in the @dag decorator
cron_dag_schedule = cron_dag_schedule()
