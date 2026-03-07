# Import Airflow libraries/SDKs
from airflow.sdk import dag, task
import pandas as pd
# Define the DA using the @dag decorator
@dag(
        dag_id="xcom_dag_kwargs"
)
def xcom_dag_kwargs():

# Define the tasks(1,2,3) using the @task decorator
    # Define the first task using the Airflow TaskFlow API
    @task.python
    def first_task(**kwargs):
        # Access the task instance object from Airflow context
        ti = kwargs['ti']
        
        # Log message indicating task execution
        print("This is the first task of the first DAG")
        
        # Simulated data extraction (e.g., data fetched from an API or database)
        fetched_data = {"data": [1,2,3,4,5]}
        
        # Push extracted data to XCom so it can be used by downstream tasks
        ti.xcom_push(key='returned_result', value=fetched_data)


    # Define the second task responsible for transforming the data
    @task.python
    def second_task(**kwargs):
        # Access the task instance
        ti = kwargs['ti']
        
        # Pull data from XCom pushed by the first task
        fetched_data = ti.xcom_pull(task_ids='first_task', key='returned_result')
        # Log message indicating transformation stage
        print('Transforming data... This is the second task of the first DAG')
        

        # NOTE: This will repeat the list rather than multiply numbers e.g. [1,2,3] * 2 → [1,2,3,1,2,3]
        transformed_data = fetched_data['data'] * 2
        
        # Store transformed data inside a dictionary
        transformed_data_dict = {'transf_data': transformed_data}
        
        # Push transformed data to XCom for the next task
        ti.xcom_push(key='returned_result', value=transformed_data_dict)


    # Define the third task responsible for loading the data
    @task.python
    def third_task(**kwargs):
        # Access the task instance
        ti = kwargs['ti']
        
        # Pull transformed data from the second task
        load_data = ti.xcom_pull(task_ids='second_task', key='returned_result')
        
        # Log message indicating load stage
        print('Loading data... This is the third task of the first DAG')
        
        # Return the data (Airflow automatically pushes return values to XCom)
        return load_data


# Instantiate the tasks
    first = first_task()
    second = second_task()
    third = third_task()

    # Define task execution order (task dependencies)
    first >> second >> third

    # Instantiate or register the DAG using the DAG ID defined in the @dag decorator
xcom_dag_kwargs = xcom_dag_kwargs()