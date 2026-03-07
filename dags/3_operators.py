# Import Airflow libraries/SDKs
from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

# Define the DA using the @dag decorator
@dag(
        dag_id="bash_dag"
)
def operator_dag():

# Define the tasks(1,2,3) using the @task decorator
    @task.python
    def first_task():
        print("This is the first task of the first DAG")

    @task.python
    def second_task():
        print("This is the second task of the first DAG")

    @task.bash
    def run_after_loop():
        return "echo https://airflow.apache.org/"

    bask_task_old = BashOperator(
    task_id="run_after_loop_old",
    bash_command="echo https://airflow.apache.org/",
)
    
# Define the tasks and their dependencies
    first = first_task()
    second = second_task()
    bash_modern = run_after_loop()
    bash_old = bask_task_old

# Set the task dependencies
    first >> second >> bash_modern >> bash_old

# Instantiate or register the DAG using the DAG ID defined in the @dag decorator
operator_dag = operator_dag()

