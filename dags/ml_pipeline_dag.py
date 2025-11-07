from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.email import EmailOperator
from airflow.models import Variable
from airflow.utils.email import send_email
import pandas as pd
import requests
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score
import joblib
import os
import json

default_args = {
    'owner': 'ml_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
    'email_on_retry': False,
}

# 1. CRAWL DATA FUNCTION
def crawl_iris_data(**context):
    """Crawl Iris dataset từ UCI repository"""
    print("Starting data crawling...")

    crawl_url = Variable.get("crawl_url")

    try:
        # Crawl data từ URL
        response = requests.get(crawl_url)
        response.raise_for_status()

        # Lưu raw data
        raw_data_path = "/opt/airflow/data/raw/iris_raw.csv"
        with open(raw_data_path, 'w') as f:
            f.write(response.text)

        print(f"Data crawled successfully. Saved to {raw_data_path}")

        # Push thông tin cho task sau
        context['ti'].xcom_push(key='raw_data_path', value=raw_data_path)
        context['ti'].xcom_push(key='data_size', value=len(response.text))

        return raw_data_path

    except Exception as e:
        print(f"Error crawling data: {e}")
        raise

# 2. ETL FUNCTION
def process_etl(**context):
    """Xử lý ETL cho Iris dataset"""
    print("Starting ETL process...")

    # Lấy path từ XCom
    raw_data_path = context['ti'].xcom_pull(task_ids='crawl_data_task', key='raw_data_path')

    # Đọc và xử lý data
    column_names = ['sepal_length', 'sepal_width', 'petal_length', 'petal_width', 'species']
    df = pd.read_csv(raw_data_path, names=column_names)

    # Data cleaning
    df = df.dropna()
    df = df[df['species'].notna()]

    # Lưu processed data
    processed_path = "/opt/airflow/data/processed/iris_processed.csv"
    df.to_csv(processed_path, index=False)

    # Thống kê data
    stats = {
        'total_samples': len(df),
        'features': len(df.columns) - 1,
        'species_distribution': df['species'].value_counts().to_dict()
    }

    print(f"ETL completed. Processed data saved to {processed_path}")
    print(f"Data statistics: {stats}")

    # Push thông tin
    context['ti'].xcom_push(key='processed_data_path', value=processed_path)
    context['ti'].xcom_push(key='data_stats', value=stats)

    return processed_path

# 3. TRAINING FUNCTION
def train_ml_model(**context):
    """Huấn luyện mô hình ML"""
    print("Starting model training...")

    # Lấy đường dẫn data đã xử lý
    processed_path = context['ti'].xcom_pull(task_ids='etl_task', key='processed_data_path')

    # Đọc data
    df = pd.read_csv(processed_path)

    # Chuẩn bị features và target
    X = df[['sepal_length', 'sepal_width', 'petal_length', 'petal_width']]
    y = df['species']

    # Split data
    test_size = float(Variable.get("test_size"))
    random_state = int(Variable.get("random_state"))

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=test_size, random_state=random_state, stratify=y
    )

    # Huấn luyện mô hình
    model = RandomForestClassifier(n_estimators=100, random_state=random_state)
    model.fit(X_train, y_train)

    # Đánh giá mô hình
    y_pred = model.predict(X_test)
    accuracy = accuracy_score(y_test, y_pred)

    # Lưu mô hình
    model_path = "/opt/airflow/data/models"
    os.makedirs(model_path, exist_ok=True)
    joblib.dump(model, os.path.join(model_path, "iris_classifier.pkl"))

    # Kết quả training
    training_results = {
        'accuracy': accuracy,
        'model_path': model_path,
        'training_samples': len(X_train),
        'test_samples': len(X_test),
        'features_used': list(X.columns)
    }

    print(f"Model training completed. Accuracy: {accuracy:.4f}")

    # Push kết quả
    context['ti'].xcom_push(key='training_results', value=training_results)
    context['ti'].xcom_push(key='model_accuracy', value=accuracy)

    return training_results

# 4. VALIDATION FUNCTION
def validate_model(**context):
    """Validate model và quyết định deploy"""
    print("Validating model...")

    # Lấy accuracy từ XCom
    accuracy = context['ti'].xcom_pull(task_ids='training_task', key='model_accuracy')
    accuracy_threshold = float(Variable.get("accuracy_threshold"))

    print(f"Model accuracy: {accuracy}, Threshold: {accuracy_threshold}")

    if accuracy >= accuracy_threshold:
        return 'deploy_task'
    else:
        return 'retrain_alert_task'

# 5. DEPLOY FUNCTION
def deploy_model(**context):
    """Triển khai mô hình"""
    print("Deploying model...")

    # Lấy thông tin training
    training_results = context['ti'].xcom_pull(task_ids='training_task', key='training_results')
    model_path = training_results['model_path']

    # Giả lập deploy process
    deploy_info = {
        'deployed_at': str(datetime.now()),
        'model_version': '1.0',
        'model_path': model_path,
        'status': 'deployed',
        'endpoint': 'https://ml-service.com/api/predict'
    }

    # Lưu deploy info
    deploy_path = "/opt/airflow/data/models/deploy_info.json"
    with open(deploy_path, 'w') as f:
        json.dump(deploy_info, f, indent=2)

    print(f"Model deployed successfully. Info saved to {deploy_path}")

    context['ti'].xcom_push(key='deploy_info', value=deploy_info)

    return deploy_info

# 6. MONITORING FUNCTION
def monitor_pipeline(**context):
    """Giám sát toàn bộ pipeline"""
    print("Monitoring pipeline...")

    # Thu thập metrics từ các task
    data_stats = context['ti'].xcom_pull(task_ids='etl_task', key='data_stats')
    training_results = context['ti'].xcom_pull(task_ids='training_task', key='training_results')
    deploy_info = context['ti'].xcom_pull(task_ids='deploy_task', key='deploy_info')

    # Tạo monitoring report
    monitor_report = {
        'timestamp': str(datetime.now()),
        'pipeline_status': 'completed',
        'data_metrics': data_stats,
        'model_metrics': training_results,
        'deployment_info': deploy_info,
        'overall_status': 'success'
    }

    # Lưu report
    report_path = "/opt/airflow/data/monitoring_report.json"
    with open(report_path, 'w') as f:
        json.dump(monitor_report, f, indent=2)

    print(f"Monitoring completed. Report saved to {report_path}")

    return monitor_report

def send_retrain_alert(**context):
    """Gửi cảnh báo khi model cần retrain"""
    accuracy = context['ti'].xcom_pull(task_ids='training_task', key='model_accuracy')
    accuracy_threshold = float(Variable.get("accuracy_threshold"))

    alert_message = f"""
    MODEL ACCURACY ALERT

    Current model accuracy: {accuracy:.4f}
    Required threshold: {accuracy_threshold}

    Model accuracy below threshold! Please check data quality and consider retraining.

    Pipeline: {context['dag'].dag_id}
    Execution Date: {context['ds']}
    """

    print(alert_message)

    # Gửi email cảnh báo
    send_email(
        to=Variable.get("notification_email"),
        subject=f"Model Accuracy Alert - {context['ds']}",
        html_content=alert_message.replace('\n', '<br>')
    )

# Định nghĩa DAG
with DAG(
    'ml_pipeline_complete',
    default_args=default_args,
    description='Complete ML Pipeline: Crawl -> ETL -> Train -> Deploy -> Monitor',
    schedule='0 6 * * 1',  # Chạy mỗi thứ 2 lúc 6:00 AM
    catchup=False,
    tags=['ml', 'pipeline', 'crawling', 'training', 'deployment'],
) as dag:

    start = EmptyOperator(task_id='start')

    # 1. CRAWL DATA TASK
    crawl_data_task = PythonOperator(
        task_id='crawl_data_task',
        python_callable=crawl_iris_data,
    )

    # 2. ETL TASK
    etl_task = PythonOperator(
        task_id='etl_task',
        python_callable=process_etl,
    )

    # 3. TRAINING TASK
    training_task = PythonOperator(
        task_id='training_task',
        python_callable=train_ml_model,
    )

    # 4. VALIDATION TASK (Branching)
    validate_task = BranchPythonOperator(
        task_id='validate_task',
        python_callable=validate_model,
    )

    # 5. DEPLOY TASK
    deploy_task = PythonOperator(
        task_id='deploy_task',
        python_callable=deploy_model,
    )

    # 6. RETRAIN ALERT TASK
    retrain_alert_task = PythonOperator(
        task_id='retrain_alert_task',
        python_callable=send_retrain_alert,
    )

    # 7. MONITORING TASK
    monitor_task = PythonOperator(
        task_id='monitor_task',
        python_callable=monitor_pipeline,
    )

    # 8. SUCCESS NOTIFICATION
    # success_email = EmailOperator(
    #     task_id='success_email',
    #     to=Variable.get("notification_email"),
    #     subject='ML Pipeline Completed Successfully - {{ ds }}',
    #     html_content="""
    #     <h3>ML Pipeline Success Report</h3>

    #     <p><strong>Pipeline:</strong> {{ dag.dag_id }}</p>
    #     <p><strong>Execution Date:</strong> {{ ds }}</p>
    #     <p><strong>Status:</strong> Completed Successfully</p>

    #     <h4>Summary:</h4>
    #     <ul>
    #         <li>Data crawling completed</li>
    #         <li>ETL processing finished</li>
    #         <li>Model training done</li>
    #         <li>Model validation passed</li>
    #         <li>Model deployed successfully</li>
    #         <li>Monitoring report generated</li>
    #     </ul>

    #     <p>Best regards,<br>ML Pipeline Team</p>
    #     """,
    #     conn_id='you_need_to_add_your_email_connection_id_here'
    # )

    success_email = EmptyOperator(
        task_id="success_email"
    )

    end = EmptyOperator(task_id='end')

    # Định nghĩa workflow
    start >> crawl_data_task >> etl_task >> training_task >> validate_task

    # Branching dựa trên validation
    validate_task >> [deploy_task, retrain_alert_task]

    # Chỉ deploy_task mới tiếp tục đến monitor
    deploy_task >> monitor_task >> success_email >> end

    # retrain_alert_task kết thúc pipeline
    retrain_alert_task >> end