import logging  # Библиотека для записи логов: начало работы, ошибки, успешное выполнение

import duckdb  # База данных для выполнения SQL и преобразования CSV в Parquet
import pendulum  # Библиотека для работы с датами и временем

from airflow import DAG  # Импортируем класс DAG — описание рабочего процесса Airflow
from airflow.models import Variable  # Импортируем механизм хранения переменных Airflow
from airflow.operators.empty import EmptyOperator  # Пустая задача (начало и конец DAG)
from airflow.operators.python import PythonOperator  # Оператор для запуска Python-функций


# ============================================================
# КОНФИГУРАЦИЯ DAG
# ============================================================

OWNER = "i.korsakov"  # Владелец DAG (информация об авторе или ответственном)

DAG_ID = "raw_from_api_to_s3"  # Уникальное имя DAG в Airflow


# ============================================================
# ИСПОЛЬЗУЕМЫЕ ТАБЛИЦЫ / СЛОИ ДАННЫХ
# ============================================================

LAYER = "raw"  # Слой данных: raw (исходные, практически необработанные данные)

SOURCE = "earthquake"  # Название источника данных: землетрясения


# ============================================================
# НАСТРОЙКИ S3 (MINIO)
# ============================================================

ACCESS_KEY = Variable.get("access_key")  # Получаем Access Key из Variables в Airflow

SECRET_KEY = Variable.get("secret_key")  # Получаем Secret Key из Variables в Airflow


# ============================================================
# ОПИСАНИЕ DAG
# ============================================================

LONG_DESCRIPTION = """
# LONG DESCRIPTION
"""  # Подробное описание DAG, отображается в интерфейсе Airflow


SHORT_DESCRIPTION = "SHORT DESCRIPTION"  # Краткое описание DAG


# ============================================================
# НАСТРОЙКИ ЗАДАЧ ПО УМОЛЧАНИЮ
# ============================================================

args = {
    "owner": OWNER,  # Указываем владельца всех задач DAG

    "start_date": pendulum.datetime(2026, 12, 1, tz="Europe/Moscow"),
    # Дата, начиная с которой Airflow должен планировать запуски DAG
    # Часовой пояс: Москва

    "catchup": True,  # Airflow должен выполнить пропущенные запуски с start_date

    "retries": 3,  # Если задача завершится ошибкой, Airflow попробует повторить её 3 раза

    "retry_delay": pendulum.duration(hours=1),
    # Интервал между повторными попытками: 1 час
}


# ============================================================
# ФУНКЦИЯ ПОЛУЧЕНИЯ ДАТ
# ============================================================

def get_dates(**context) -> tuple[str, str]:
    # Функция получает контекст выполнения задачи Airflow
    # **context позволяет передать в функцию именованные аргументы
    # tuple[str, str] означает, что функция вернёт два значения типа str

    start_date = context["data_interval_start"].format("YYYY-MM-DD")
    # Получаем начало временного интервала текущего запуска DAG
    # Например: 2025-05-01

    end_date = context["data_interval_end"].format("YYYY-MM-DD")
    # Получаем конец временного интервала текущего запуска DAG
    # Например: 2025-05-02

    return start_date, end_date
    # Возвращаем обе даты
    # Их можно получить так: start_date, end_date = get_dates(**context)


# ============================================================
# ОСНОВНАЯ ФУНКЦИЯ: ПОЛУЧЕНИЕ ДАННЫХ И ЗАГРУЗКА В S3
# ============================================================

def get_and_transfer_api_data_to_s3(**context):
    # Основная функция, которую будет запускать PythonOperator
    # Она получает данные из API и сохраняет их в MinIO


    start_date, end_date = get_dates(**context)
    # Вызываем предыдущую функцию
    # Получаем дату начала и окончания интервала


    logging.info(f"💻 Start load for dates: {start_date}/{end_date}")
    # Записываем в лог информацию о начале загрузки
    # f перед строкой позволяет вставлять значения переменных внутрь текста


    con = duckdb.connect()
    # Создаём подключение к DuckDB
    # con — объект подключения, через который будем выполнять SQL-запросы


    con.sql(
        f"""
        SET TIMEZONE='UTC';
        -- Устанавливаем часовой пояс UTC для DuckDB

        INSTALL httpfs;
        -- Устанавливаем расширение httpfs
        -- Оно позволяет DuckDB работать с HTTP, HTTPS и S3

        LOAD httpfs;
        -- Загружаем установленное расширение в текущую сессию DuckDB

        SET s3_url_style = 'path';
        -- Устанавливаем формат S3-адреса path-style
        -- Это необходимо для корректной работы с MinIO

        SET s3_endpoint = 'minio:9000';
        -- Указываем адрес MinIO
        -- minio — имя сервиса в Docker Compose
        -- 9000 — порт MinIO для S3 API

        SET s3_access_key_id = '{ACCESS_KEY}';
        -- Указываем Access Key для подключения к MinIO

        SET s3_secret_access_key = '{SECRET_KEY}';
        -- Указываем Secret Key для подключения к MinIO

        SET s3_use_ssl = FALSE;
        -- Отключаем SSL
        -- Используем обычное HTTP-соединение, а не HTTPS


        COPY
        (
            -- Начинаем SQL-запрос, результат которого нужно сохранить в файл

            SELECT
                *
                -- Выбираем все столбцы из полученного CSV

            FROM
                read_csv_auto(
                    'https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime={start_date}&endtime={end_date}'
                ) AS res
                -- read_csv_auto() скачивает CSV по указанному URL
                -- Автоматически определяет типы данных столбцов
                -- starttime — дата начала выборки
                -- endtime — дата окончания выборки
                -- AS res — задаём псевдоним (алиас) для результата

        )

        TO 's3://prod/{LAYER}/{SOURCE}/{start_date}/{start_date}_00-00-00.gz.parquet';
        -- Сохраняем результат SQL-запроса в Parquet-файл
        -- prod — имя бакета MinIO
        -- raw — слой данных
        -- earthquake — источник данных
        -- start_date — папка с датой загрузки
        -- .gz.parquet — формат Parquet со сжатием GZIP

        """,
    )
    # Выполняем весь SQL-код через DuckDB


    con.close()
    # Закрываем подключение к DuckDB
    # Освобождаем ресурсы


    logging.info(f"✅ Download for date success: {start_date}")
    # Записываем в лог сообщение об успешном завершении загрузки


# ============================================================
# СОЗДАНИЕ DAG И ОПРЕДЕЛЕНИЕ ПОСЛЕДОВАТЕЛЬНОСТИ ЗАДАЧ
# ============================================================

with DAG(
    dag_id=DAG_ID,  # Уникальный идентификатор DAG

    schedule_interval="0 5 * * *",
    # Расписание запуска в формате CRON
    # 0 5 * * * означает каждый день в 05:00

    default_args=args,  # Передаём настройки задач, которые определили выше

    tags=["s3", "raw"],  # Теги для удобного поиска DAG в интерфейсе Airflow

    description=SHORT_DESCRIPTION,  # Краткое описание DAG

    concurrency=1,  # Максимум одна одновременно выполняющаяся задача этого DAG

    max_active_tasks=1,  # Максимум одна активная задача одновременно внутри DAG

    max_active_runs=1,  # Максимум один активный запуск DAG одновременно

) as dag:

    dag.doc_md = LONG_DESCRIPTION
    # Добавляем подробное описание DAG в интерфейс Airflow


    start = EmptyOperator(
        task_id="start",
        # Создаём пустую задачу с именем start
        # Она обозначает начало процесса
    )


    get_and_transfer_api_data_to_s3 = PythonOperator(
        task_id="get_and_transfer_api_data_to_s3",
        # Имя задачи, которое будет отображаться в Airflow

        python_callable=get_and_transfer_api_data_to_s3,
        # Указываем Python-функцию, которую должен выполнить Airflow
    )


    end = EmptyOperator(
        task_id="end",
        # Создаём пустую задачу с именем end
        # Она обозначает завершение процесса
    )


    start >> get_and_transfer_api_data_to_s3 >> end
    # Определяем последовательность выполнения задач:
    #
    # 1. start — начало
    # 2. get_and_transfer_api_data_to_s3 — загрузка данных из API в MinIO
    # 3. end — завершение
    #
    # Оператор >> означает, что следующая задача зависит от предыдущей
