# Import Airflow libraries/SDKs
from airflow.sdk import dag, task

# Define the DA using the @dag decorator
@dag(
        dag_id="first_dag"
)
def first_dag():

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
first_dag = first_dag()

