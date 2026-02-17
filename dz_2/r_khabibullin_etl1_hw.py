from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from datetime import datetime

from pendulum import datetime, duration, parse
from pathlib import Path
import pandas as pd
import logging
import io
import numpy as np


#Название репозитория = Ваш логин
REPOSITORY_NAME = Path(__file__).parent.name.replace(".", "_")
TASK = "etl1_hw"
S3_SRC_BUCKET_NAME = "culab-files-prod"
S3_DST_BUCKET_NAME = "culab-student-files"


#Аргументы для Task
DEFAULT_ARGS = {
    "owner": "de_course",
    "retries": 1,
    "retry_delay": duration(minutes=1),
    "execution_timeout": duration(seconds=300),
}

#Создаем DAG
@dag(
    dag_id=f"{REPOSITORY_NAME}_{TASK}",
    start_date=datetime(2025, 1, 1, tz="UTC"),
    # CROM раписание
    schedule="0 0 * * *",
    tags=['de_2026_etl1_hw', TASK],
    default_args=DEFAULT_ARGS,
    catchup=False,
    dagrun_timeout=duration(minutes=60),
)
def pipeline():

    @task
    def s3_last_7_days(src_aws_conn_id=None):
        # Получаем контекст Task
        context = get_current_context()
        ed = context.get("execution_date")
        ex_date = ed.date()
        first_date = ex_date.add(days=-6)
        date_list = []


        # Подключимся к S3
        s3 = S3Hook(aws_conn_id=src_aws_conn_id)
        result = []

        for i in range(0, 7):
            current = first_date.add(days=i)
            # Путь к файлу
            src_path = f"files/public/data_engineering/data_streams/ds_flights_usdom_24/{current}/"
            logging.info("PATH TO FOLDER: " + src_path)
            # Получим весь список файлов в папке за сегодня
            files = s3.list_keys(bucket_name=S3_SRC_BUCKET_NAME, prefix=src_path)
            result.extend(files)
            logging.info(f"Добавлено файлов: {len(files)}")

        return result
    

    @task
    def s3_copy_and_transform_files(files=None, src_aws_conn_id=None, dst_aws_conn_id=None):
        local_files = []
        for file in files:
            local_files.append(s3_copy_file(file, src_aws_conn_id, dst_aws_conn_id))
        
        total_df = pd.DataFrame()
        for local_file in local_files:
            # Сохраним результат в Dataframe
            df = pd.read_csv(local_file, compression='gzip')
            logging.info("Выгружен в df:"+local_file)
            total_df = pd.concat([total_df, df], ignore_index=True)
        
        total_df['is_delay'] = np.where(total_df['DepDelayMinutes'] > 0, 1, 0)
        df_group = total_df.sort_values(['Tail_Number', 'FlightDate']).groupby('Tail_Number').agg(
            cnt_flights = ('Reporting_Airline', 'count'),
            last_flight = ('FlightDate', 'max'),
            avg_delay = ('DepDelayMinutes', 'mean'),
            max_delay = ('DepDelayMinutes', 'max'),
            delay_rate = ('is_delay', 'mean')
        ).reset_index(drop=False)
        df_group['loaded_dttm'] = pd.Timestamp.now(tz='UTC')
        
        buffer = io.BytesIO()

        # Сохраняем CSV в памяти
        df_group.to_parquet(buffer, engine="pyarrow", index=False, compression="snappy")

        # Смещаем указатель буфера в начало
        buffer.seek(0)

        # Путь, куда пишем
        # users/<ваш_логин>/flights_7d_mart/
        # flights_<ds_nodash>.snappy.parquet
        dst_path = f"users/{REPOSITORY_NAME}/flights_7d_mart/"
        context = get_current_context()
        ds = context.get('ds')
        dst_file = f"flights_{ds}.snappy.parquet"
        logging.info("Файл создан:" + dst_path + dst_file)

        s3_dst = S3Hook(aws_conn_id=dst_aws_conn_id)

        # Сохраняем байты в S3
        s3_dst.load_bytes(
            bytes_data=buffer.getvalue(),
            bucket_name=S3_DST_BUCKET_NAME,
            key=dst_path + dst_file,
            replace=True
        )

    def s3_copy_file(last_file=None, src_aws_conn_id=None, dst_aws_conn_id=None):
        # Получаем контекст Task
        context = get_current_context()

        # Скачаем файл
        s3_src = S3Hook(aws_conn_id=src_aws_conn_id)

        local_file_name = s3_src.download_file(
            bucket_name=S3_SRC_BUCKET_NAME,
            key=last_file
        )
        logging.info("LOADED FILE: " + local_file_name)
        return local_file_name


    files = s3_last_7_days(
        src_aws_conn_id="public_files_s3"
    )

    s3_copy_and_transform_files(
        files = files,
        src_aws_conn_id="public_files_s3",
        dst_aws_conn_id=f"{REPOSITORY_NAME}_s3"
    )

pipeline()