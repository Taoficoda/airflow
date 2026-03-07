# Import Airflow libraries/SDKs
from airflow.sdk import dag, task

# Define the DA using the @dag decorator
@dag(
        dag_id="xcom_dag_auto"
)
def xcom_dag_auto():

# Define the tasks(1,2,3) using the @task decorator
    @task.python
    def first_task():
        print("This is the first task of the first DAG")
        fetched_data = {"data":[1,2,3,4,5]}
        return fetched_data

    @task.python
    def second_task(data:dict):
        fetched_data = data['data']
        transformed_data = fetched_data*2
        transformed_data_dict = {'trasf_data':transformed_data}
        return transformed_data_dict 
    

    @task.python
    def third_task(data:dict):
        load_data = data
        return load_data
        


# Define the tasks and their dependencies
    first = first_task()
    second = second_task(first)
    third = third_task(second)


# Set the task dependencies.(Not required as airflow will pickup dependencies based on the parse argument)
    first >> second >> third

# Instantiate or register the DAG using the DAG ID defined in the @dag decorator
xcom_dag_auto = xcom_dag_auto()

