# Import Airflow TaskFlow API decorators for defining DAGs and tasks
from airflow.sdk import dag, task


# Define the DAG using the @dag decorator
# dag_id uniquely identifies the workflow inside Airflow
@dag(
        dag_id="xcom_dag_parallel"
)
def xcom_dag_parallel():

# -----------------------------
# TASK DEFINITIONS
# -----------------------------
# Define tasks using the TaskFlow API (@task decorator)
# Each function below becomes an Airflow task

    # First task: Extract data from different simulated sources
    @task.python
    def first_task(**kwargs):
        # Access the task instance object from Airflow runtime context
        ti = kwargs['ti']
        
        # Log message to show that the task is running
        print("This is the first task of the first DAG")
        
        # Simulated data extraction
        # Example: data retrieved from API, database, or raw files
        extracted_data = {
                            "raw_data": [1,2,3,4,5],
                            "api_data": [1,2,3,4,5],
                            "db_extracted_data":[6,7,8,9,10]
                          }

        # Push extracted data into XCom so downstream tasks can access it
        ti.xcom_push(key='returned_result', value=extracted_data)


    # Second task: Transform API data
    @task.python
    def second_task(**kwargs):
        # Access task instance
        ti = kwargs['ti']

        # Pull extracted data from the first task using XCom
        transform_data = ti.xcom_pull(task_ids='first_task', key='returned_result')

        # Log transformation stage
        print('Transforming data... This is the second task of the first DAG')

        # Perform transformation on API data
        transformed_api_data = transform_data['api_data'] * 5

        # Store transformed result in dictionary format
        api_data_dict = {'transf_data': transformed_api_data}
        
        # Push transformed API data back to XCom for downstream consumption
        ti.xcom_push(key='returned_result', value=api_data_dict)


    # Third task: Transform raw file data
    @task.python
    def third_task(**kwargs):
        # Access the task instance
        ti = kwargs['ti']
        
        # Pull extracted data from first task via XCom
        raw_data_files = ti.xcom_pull(task_ids='first_task', key='returned_result')
        
        # Log loading stage
        print('Loading data... This is the third task of the first DAG')
        
        # Perform transformation on raw file data
        raw_data_transformed =  raw_data_files['raw_data'] * 10

        # Push transformed raw data into XCom
        ti.xcom_push(key='returned_result', value=raw_data_transformed)

        # Note: Returning a value would also automatically push it to XCom


    # Fourth task: Transform database extracted data
    @task.python
    def fourth_task(**kwargs):
        # Access task instance
        ti = kwargs['ti']
        
        # Pull extracted data from first task
        raw_db_data = ti.xcom_pull(task_ids='first_task', key='returned_result')
        
        # Log processing stage
        print('Loading data... This is the third task of the first DAG')
        
        # Extract database data
        db_data = raw_db_data['db_extracted_data']

        # Apply transformation logic
        db_data_transformed = db_data * 100

        # Return value (Airflow automatically stores return values in XCom)
        return db_data_transformed


    # Final task: Simulated load stage
    # Collects transformed data from all transformation tasks
    @task.bash
    def load_task(**kwargs):
        # Access task instance
        ti = kwargs['ti']

        # Log execution message
        print('This is the load task of the first DAG')

        # Pull transformed data from upstream tasks using XCom
        trans_api_data = ti.xcom_pull(task_ids='second_task', key='returned_result')
        trans_db_data = ti.xcom_pull(task_ids='third_task', key='returned_result')
        trans_raw_data = ti.xcom_pull(task_ids='fourth_task', key='returned_result')
        
        # Return bash command that Airflow will execute
        return 'echo "Transformation successful"'
        # formed data from the second task


# -----------------------------
# TASK INSTANTIATION
# -----------------------------
# Instantiate the tasks so they become nodes in the DAG
    first = first_task()
    second = second_task()
    third = third_task()
    fourth = fourth_task()
    load_task = load_task()


# -----------------------------
# TASK DEPENDENCY GRAPH
# -----------------------------
# Define task execution order
# first task runs first, then second/third/fourth run in parallel,
# and finally load_task runs after all three finish
    first >> [second, third, fourth] >> load_task


# Register the DAG in Airflow
# This makes the DAG visible in the Airflow UI
xcom_dag_parallel = xcom_dag_parallel()