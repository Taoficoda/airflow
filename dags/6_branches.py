# Import Airflow TaskFlow API decorators used for defining DAGs and tasks
from airflow.sdk import dag, task


# Define the DAG using the @dag decorator
# dag_id uniquely identifies this workflow in Airflow
@dag(
        dag_id="branching_dag"
)
def branching_dag():

# -----------------------------------
# TASK DEFINITIONS
# -----------------------------------
# Each function decorated with @task becomes an Airflow task

    # First task: Extract data from simulated sources
    @task.python
    def extraction_task(**kwargs):
        # Access the task instance object from the Airflow runtime context
        ti = kwargs['ti']
        
        # Log message showing task execution
        print("This is the first task of the first DAG")
        
        # Simulated data extraction
        # Example sources: API, database, raw files
        extracted_data = {
                            "raw_data": [1,2,3,4,5],
                            "api_data": [1,2,3,4,5],
                            "db_extracted_data":[6,7,8,9,10],
                            "weekend": False   # Boolean flag used for branching decision
                          }

        # Push extracted data to XCom so downstream tasks can access it
        ti.xcom_push(key='returned_result', value=extracted_data)


    # Second task: Transform API data
    @task.python
    def api_transformation(**kwargs):
        # Access task instance
        ti = kwargs['ti']

        # Pull extracted data from the extraction_task via XCom
        transform_data = ti.xcom_pull(task_ids='extraction_task', key='returned_result')

        # Log transformation stage
        print('Transforming data... This is the second task of the first DAG')

        # Perform transformation on API data
        transformed_api_data = transform_data['api_data'] * 5

        # Store transformed data inside dictionary
        api_data_dict = {'transf_data': transformed_api_data}
        
        # Push transformed API data into XCom
        ti.xcom_push(key='returned_result', value=api_data_dict)


    # Third task: Transform raw data files
    @task.python
    def raw_data_transformation(**kwargs):
        # Access task instance
        ti = kwargs['ti']
        
        # Pull extracted raw data from first task
        raw_data_files = ti.xcom_pull(task_ids='extraction_task', key='returned_result')
        
        # Log transformation stage
        print('Loading data... This is the third task of the first DAG')
        
        # Apply transformation logic
        raw_data_transformed =  raw_data_files['raw_data'] * 10

        # Push transformed raw data into XCom
        ti.xcom_push(key='returned_result', value=raw_data_transformed)

        # Return values are also automatically pushed to XCom


    # Fourth task: Transform database extracted data
    @task.python
    def db_data_transformation(**kwargs):
        # Access task instance
        ti = kwargs['ti']
        
        # Pull extracted database data from first task
        raw_db_data = ti.xcom_pull(task_ids='extraction_task', key='returned_result')
        
        # Log processing stage
        print('Loading data... This is the third task of the first DAG')
        
        # Extract database data
        db_data = raw_db_data['db_extracted_data']

        # Perform transformation
        db_data_transformed = db_data * 100

        # Return transformed result (Airflow automatically stores return values in XCom)
        return db_data_transformed


    # Branching task: Decide which path the workflow should follow
    @task.branch
    def decide_which_path(**kwargs):
        # Access task instance
        ti = kwargs['ti']
        
        # Retrieve extracted data from XCom
        extracted_data = ti.xcom_pull(task_ids='extraction_task', key='returned_result')
        
        # Log decision stage
        print('Deciding which path to take... This is the decider task of the first DAG')
        
        # Conditional branching based on weekend flag
        if extracted_data['weekend']:
            # If weekend is True, skip loading step
            return 'no_load_task'
        else:
            # Otherwise proceed with normal loading
            return 'load_task'


    # Task responsible for loading transformed data
    @task.bash
    def load_task(**kwargs):
        # Access task instance
        ti = kwargs['ti']

        # Log execution message
        print('This is the load task of the first DAG')

        # Pull transformed data from upstream transformation tasks
        trans_api_data = ti.xcom_pull(task_ids='api_transformation', key='returned_result')
        trans_db_data = ti.xcom_pull(task_ids='db_data_transformation', key='returned_result')
        trans_raw_data = ti.xcom_pull(task_ids='raw_data_transformation', key='returned_result')
        
        # Bash command executed by Airflow worker
        return 'echo "Transformation successful"'


    # Alternative branch executed if weekend flag is True
    @task.bash
    def no_load_task(**kwargs):
        print('No loading for weekend data...')
        return 'echo "No loading for weekend data"'


# -----------------------------------
# TASK INSTANTIATION
# -----------------------------------
# Instantiate tasks so they become nodes in the DAG
    extraction_task = extraction_task()
    api_transformation = api_transformation()
    raw_data_transformation = raw_data_transformation()
    db_data_transformation = db_data_transformation()
    load_task = load_task()
    no_load_task = no_load_task()


# -----------------------------------
# DAG EXECUTION FLOW / DEPENDENCIES
# -----------------------------------
# 1. extraction_task runs first
# 2. Three transformation tasks run in parallel
# 3. decide_which_path determines the next branch
# 4. Either load_task OR no_load_task executes

    extraction_task >> [api_transformation, raw_data_transformation, db_data_transformation] >> decide_which_path() >> [load_task, no_load_task]


# Register the DAG with Airflow so it appears in the UI
branching_dag = branching_dag()