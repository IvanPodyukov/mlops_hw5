from datetime import datetime, timedelta
import os, sys, pickle, json
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
import random
import logging


# BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
# sys.path.append(BASE_DIR)

# Ensure project root is on path so models package can be imported in Airflow
PROJECT_ROOT = str(Path(__file__).resolve().parents[1])
if PROJECT_ROOT not in sys.path:
    sys.path.append(PROJECT_ROOT)

from threshold_model import ThresholdModel

log = logging.getLogger('airflow.task')

MODEL_VERSION = os.getenv('MODEL_VERSION', 'v1.0.0')

default_args = {
    'owner': 'mlops',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=1),
}

def task_train_model(**context):
    """Train (create) a ThresholdModel and save artifact."""
    import pickle
    out_dir = Path(PROJECT_ROOT) / 'models'
    out_dir.mkdir(parents=True, exist_ok=True)
    model = ThresholdModel(threshold=0.5 + random.uniform(-0.1, 0.1))
    model_path = out_dir / f'model_{MODEL_VERSION}.pkl'
    with open(model_path, 'wb') as f:
        pickle.dump(model, f)
    log.info('Model saved to %s', model_path)
    context['ti'].xcom_push(key='model_path', value=str(model_path))

def task_evaluate_model(**context):
    """Evaluate model on synthetic validation data and push metrics. Returns branch id"""
    import pickle, random
    model_path = context['ti'].xcom_pull(key='model_path', task_ids='train_model')
    if not model_path:
        raise RuntimeError('No model found for evaluation')
    with open(model_path, 'rb') as f:
        model = pickle.load(f)
    # Create synthetic validation data
    n = 200
    correct = 0
    for _ in range(n):
        features = [random.random() for _ in range(5)]
        pred = model.predict(features)
        truth = 1 if (sum(features)/len(features)) > 0.5 else 0
        if pred == truth:
            correct += 1
    accuracy = correct / n
    metrics = {'accuracy': accuracy}
    log.info('Evaluation metrics: %s', metrics)
    context['ti'].xcom_push(key='eval_metrics', value=json.dumps(metrics))
    threshold = float(os.getenv('ACCURACY_THRESHOLD', '0.7'))
    return 'deploy_model' if accuracy >= threshold else 'abort_deploy'

def task_deploy_model(**context):
    """Simulate model registration and deployment by copying to production path."""
    import shutil
    model_path = context['ti'].xcom_pull(key='model_path', task_ids='train_model')
    if not model_path:
        raise RuntimeError('No model to deploy')
    prod_dir = Path(PROJECT_ROOT) / 'deployed_models'
    prod_dir.mkdir(parents=True, exist_ok=True)
    dest = prod_dir / f'model_production_{MODEL_VERSION}.pkl'
    shutil.copy(model_path, dest)
    log.info('Deployed model to %s', dest)
    context['ti'].xcom_push(key='deployed_path', value=str(dest))

def task_notify_success(**context):
    """Send notification about successful deployment. Method controlled by NOTIFY_METHOD env var."""
    method = os.getenv('NOTIFY_METHOD', 'print').lower()
    deployed = context['ti'].xcom_pull(key='deployed_path', task_ids='deploy_model')
    message = f"Новая модель {MODEL_VERSION} успешно задеплоена. Путь: {deployed}"
    if method == 'telegram':
        token = os.getenv('TELEGRAM_BOT_TOKEN')
        chat_id = os.getenv('TELEGRAM_CHAT_ID')
        if not token or not chat_id:
            log.warning('Telegram credentials not set; skipping')
            return
        import requests
        url = f'https://api.telegram.org/bot{token}/sendMessage'
        requests.get(url, params={'chat_id': chat_id, 'text': message})
        log.info('Telegram notification sent')
    else:
        log.info('Notify (print): %s', message)

with DAG(
    dag_id='ml_retrain_pipeline',
    default_args=default_args,
    description='ML retraining pipeline with conditional deploy and notifications',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['ml', 'retrain']
) as dag:

    train = PythonOperator(
        task_id='train_model',
        python_callable=task_train_model,
        provide_context=True
    )

    evaluate = BranchPythonOperator(
        task_id='evaluate_model',
        python_callable=task_evaluate_model,
        provide_context=True
    )

    deploy = PythonOperator(
        task_id='deploy_model',
        python_callable=task_deploy_model,
        provide_context=True
    )

    abort = EmptyOperator(
        task_id='abort_deploy'
    )

    notify = PythonOperator(
        task_id='notify_success',
        python_callable=task_notify_success,
        provide_context=True
    )

    # Flow: train >> evaluate -> (deploy or abort) -> notify (only after deploy)
    train >> evaluate
    evaluate >> deploy >> notify
    evaluate >> abort
