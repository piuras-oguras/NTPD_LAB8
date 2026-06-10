from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score
import joblib
import os
import shutil

def retrain_model():
    # wczytywanie danych
    df = pd.read_csv("/opt/airflow/data/data.csv")

    # podział danych
    X = df.drop("target", axis=1)
    y = df["target"]
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    # trenowanie modelu
    clf = RandomForestClassifier(random_state=42)
    clf.fit(X_train, y_train)

    # predykcja
    y_pred = clf.predict(X_test)

    # dokładność
    new_accuracy = accuracy_score(y_test, y_pred)
    print(f"New Accuracy: {new_accuracy}")

    # tworzenie folderu dla modelów archiwalnych
    os.makedirs("/opt/airflow/models/archive", exist_ok=True)

    # tworzenie folderu dla modelu produkcyjnego
    os.makedirs("/opt/airflow/models/production", exist_ok=True)

    # wersjonowanie modelu
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    archive_model_path = f"/opt/airflow/models/archive/rf_model_{timestamp}.pkl"
    production_model_path = "/opt/airflow/models/production/model.pkl"

    joblib.dump(clf, archive_model_path)

    if not os.path.exists(production_model_path):
        shutil.copy(
            archive_model_path,
            production_model_path,
        )
        
        return

    old_model = joblib.load(production_model_path)

    old_predictions = old_model.predict(X_test)
    old_accuracy = accuracy_score(y_test, old_predictions)
    print(f"Old Accuracy: {old_accuracy}")

    if new_accuracy > old_accuracy:
        shutil.copy(archive_model_path, production_model_path)
        print("New model is better than old model")

    else:
        print("New model is NOT better than old model")

default_args = {
    "owner": "admin",
    "start_date": datetime(2026, 5, 18),
}

with DAG(
    dag_id="retrain_model_dag",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
) as dag:

    retrain_task = PythonOperator(
        task_id="retrain_model",
        python_callable=retrain_model
    )
