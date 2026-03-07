# Import Airflow libraries/SDKs
from airflow.sdk import dag, task

# Define the DA using the @dag decorator
@dag(
        dag_id="versioned_dag"
)
def versioned_dag():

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

    @task
    def version():
        print("This is the version task of the version 2.0")
# Define the tasks and their dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    version = version()

# Set the task dependencies
    first >> second >> third >>  version

# Instantiate or register the DAG using the DAG ID defined in the @dag decorator
versioned_dag = versioned_dag()

