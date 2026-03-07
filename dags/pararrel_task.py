# Import Airflow libraries/SDKs
from airflow.sdk import dag, task
import pandas as pd

# Define the DA using the @dag decorator
@dag(
        dag_id="xcom_dag_parallel"
)
def xcom_dag_parallel():

# Define the tasks(1,2,3) using the @task decorator
    # Define the first task using the Airflow TaskFlow API
    @task.python
    def first_task(**kwargs):
        # Access the task instance object from Airflow context
        ti = kwargs['ti']
        
        # Log message indicating task execution
        print("This is the first task of the first DAG")
        
        # Simulated data extraction (e.g., data fetched from an API or database)
        extracted_data = {"raw_data": [1,2,3,4,5],
                            "api_data": [1,2,3,4,5],
                            "db_extracted_data":[6,7,8,9,10]
                          }
        # Push extracted data to XCom so it can be used by downstream tasks
        ti.xcom_push(key='returned_result', value=extracted_data)

    # Define the second task responsible for transforming the data
    @task.python
    def second_task(**kwargs):
        # Access the task instance
        ti = kwargs['ti']
        # Pull data from XCom pushed by the first task
        transform_data = ti.xcom_pull(task_ids='first_task', key='returned_result')
        # Log message indicating transformation stage
        print('Transforming data... This is the second task of the first DAG')
        transformed_api_data = transform_data['api_data'] * 5

        # Store transformed data inside a dictionary
        api_data_dict = {'transf_data': transformed_api_data}
        
        # Push transformed data to XCom for the next task
        ti.xcom_push(key='returned_result', value=api_data_dict)


    # Define the third task responsible for loading the data
    @task.python
    def third_task(**kwargs):
        # Access the task instance
        ti = kwargs['ti']
        
        # Pull transformed data from the second task
        raw_data_files = ti.xcom_pull(task_ids='first_task', key='returned_result')
        
        # Log message indicating load stage
        print('Loading data... This is the third task of the first DAG')
        
        raw_data_transformed =  raw_data_files['raw_data'] * 10

        ti.xcom_push(key='returned_result', value=raw_data_transformed)

        # Return the data (Airflow automatically pushes return values to XCom)

    @task.python
    def fourth_task(**kwargs):
        # Access the task instance
        ti = kwargs['ti']
        
        # Pull transformed data from the second task
        raw_db_data = ti.xcom_pull(task_ids='first_task', key='returned_result')
        
        # Log message indicating load stage
        print('Loading data... This is the third task of the first DAG')
        
        db_data = raw_db_data['db_extracted_data'].ToList()
        db_data_transformed = [elem * 100 for elem in db_data]
        return db_data_transformed

    @task.bash
    def load_task(**kwargs):
        # Access the task instance
        ti = kwargs['ti']
        print('This is the load task of the first DAG')
        trans_api_data = ti.xcom_pull(task_ids='second_task', key='returned_result')
        trans_db_data = ti.xcom_pull(task_ids='third_task', key='returned_result')
        trans_raw_data = ti.xcom_pull(task_ids='fourth_task', key='returned_result')
        
        return 
        # Pull transformed data from the second task

# Instantiate the tasks
    first = first_task()
    second = second_task()
    third = third_task()
    fourth = fourth_task()
    load_task


    # Define task execution order (task dependencies)
    first >> [second, third, fourth] >> load_task

    # Instantiate or register the DAG using the DAG ID defined in the @dag decorator
xcom_dag_parallel = xcom_dag_parallel()