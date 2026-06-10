# Sprawozdanie nr 8
![PBS WTIiE logo CMYK poziom PL-01.png](https://pbs.edu.pl/upload/media/default/0001/01/b6cecfbda538ed95961609f41725eeecb1c0aaff.svg) <br>
**Nazwa ćwiczenia:** Dynamiczne re-trenowanie modeli ML <br>
**Przedmiot:** Nowoczesne techniki przetwarzania danych [LAB]<br>
**Student grupa:** Szymon Piórkowski, gr I <br>
**Data ćwiczeń:** 6.05.2026 r. <br>
**Data oddania sprawozdania:** 10.06.2026 r. <br>

## 1. Cel ćwiczenia

Celem ćwiczenia jest zapoznanie się z Automatycznym re-trenowaniem modeli ML w odpowiednich odstępach czasu lub w reakcji na zdarzenia; Harmonogramowanie tych zadań za pomocą Apache Airflow; Wersjonowanie nowo wytrenowanych modeli w celu utrzymywania porządku i szybkiego przywrócenia wcześniejszych wersji.

## 2. Przebieg ćwiczenia

### **Część właściwa zadania**

### Zadanie 1: 
1. Zainstaluj i skonfiguruj Apache Airflow w swoim środowisku (np. w lokalnym kontenerze Docker lub wirtualnym środowisku Python)

W pierwszym kroku przygotowano strukturę katalogów dla środowiska Apache Airflow. Utworzono katalogi na pliki DAG, logi oraz dodatkowe wtyczki.

![Zrzut ekranu 2026-06-09 162558.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-06-09%20162558.png)

Przygotowano plik `docker-compose.yaml`, który odpowiada za konfigurację i uruchomienie kontenera Apache Airflow. Określono port dostępu do aplikacji, zmienne środowiskowe oraz mapowanie katalogów pomiędzy hostem a kontenerem.


```yaml
services:
  airflow:
    build: .
    container_name: airflow_lab8

    ports:
        - "8080:8080"
    environment:
        AIRFLOW__CORE__EXECUTOR: SequentialExecutor
        AIRFLOW__CORE__LOAD_EXAMPLES: "False"
        AIRFLOW__CORE__DAGS_FOLDER: /opt/airflow/dags_folder

    volumes:
        - ./dags_folder:/opt/airflow/dags_folder
        - ./logs:/opt/airflow/logs
        - ./plugins:/opt/airflow/plugins
        - ./data:/opt/airflow/data
        - ./models:/opt/airflow/models

    command: >
      bash -c "
      airflow db init &&
      airflow users create
      --username admin
      --password admin
      --firstname Admin
      --lastname User
      --role Admin
      --email xyz@example.com || true &&
      airflow webserver --port 8080 &
      airflow scheduler
      "

```
Rozszerzono obraz Apache Airflow o dodatkowe biblioteki. Przygotowano plik Dockerfile, który instaluje wymagane biblioteki z pliku `requirements.txt`.

```Dockerfile
FROM apache/airflow:2.9.1

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt
```

Uruchomiono środowisko. Został zbudowany obraz Docker, a następnie uruchomiony kontener z Apache Airflow.

```powershell
docker compose up
```
![Zrzut ekranu 2026-05-18 225614.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-18%20225614.png)
![Zrzut ekranu 2026-05-18 225739.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-18%20225739.png)

2. Upewnij się, że potrafisz uruchomić Airflow i zalogować się do UI (interfejsu użytkownika) w przeglądarce;

Po poprawnym uruchomieniu kontenera, uzyskano dostęp do interfejsu Apache Airflow pod adresem `http://localhost:8080`.

![Zrzut ekranu 2026-05-18 230100.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-18%20230100.png)

Następnie zalogowano się do systemu przy użyciu wcześniej utworzonego konta administratora. Logowanie odbyło się pomyślnie. 

![Zrzut ekranu 2026-05-18 230128.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-18%20230128.png)

3. Ustaw dags_folder (w pliku konfiguracyjnym airflow.cfg lub w zmiennych środowiskowych) tak, aby móc umieszczać w nim swoje DAGi;

Skonfigurowano katalog `dags_folder`. Katalog ten został wskazany za pomocą zmiennej środowiskowej `AIRFLOW__CORE__DAGS_FOLDER` oraz zmapowany do lokalnego folderu projektu. 


![Zrzut ekranu 2026-06-09 162558.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-06-09%20162558.png)
```yaml
    environment:
        AIRFLOW__CORE__EXECUTOR: SequentialExecutor
        AIRFLOW__CORE__LOAD_EXAMPLES: "False"
        AIRFLOW__CORE__DAGS_FOLDER: /opt/airflow/dags_folder

    volumes:
        - ./dags_folder:/opt/airflow/dags_folder
        - ./logs:/opt/airflow/logs
        - ./plugins:/opt/airflow/plugins
        - ./data:/opt/airflow/data
        - ./models:/opt/airflow/models
```

### Zadanie 2: 

1. Utwórz nowy plik DAG (np. retrain_model_dag.py) w folderze dags;

Utworzono plik `retrain_model_dag.py` w katalogu `dags_folder`. Jest to plik definiujący przepływ pracy, który będzie odpowiedzialny za automatyczne re-trenowanie modelu ML.

![Zrzut ekranu 2026-06-09 162621.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-09%20162621.png)

2. W pliku zdefiniuj przepływ danych, który: Pobierze nowy zbiór danych (np. z lokalnego pliku CSV lub bazy danych); Wytrenuje nową wersję modelu (np. klasyfikacja binarna lub regresja); Zapisze wytrenowany model w określonym miejscu (np. w folderze models/ z uwzględnieniem wersjonowania); Wykona prostą walidację (np. raport z accuracy)

Przygotowano prosty zbiór danych zawierający dwie cechy wejściowe oraz zmienną docelową wykorzystywaną podczas klasyfikacji. 

Zbiór danych:
```csv
feature1,feature2,target
1,2,0
2,3,0
3,4,1
4,5,1
5,6,1
6,7,0
7,8,1
8,9,0
```

Utworzono definicję DAG-a odpowiedzialnego za cały proces uczenia modelu. Zadanie wykonuje wczytywanie danych z pliku CSV, podział zbioru na część treningową i testową, trenowanie modelu Random Forest, obliczenie dokładności klasyfikacji oraz zapis wytrenowanego modelu z wykorzystaniem wersjonowania opartego na znaczniku czasu.

```python
from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score
import joblib
import os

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
    accuracy = accuracy_score(y_test, y_pred)
    print(f"Accuracy: {accuracy}")

    # tworzenie folderu models
    os.makedirs("/opt/airflow/models", exist_ok=True)

    # wersjonowanie modelu
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    model_path = f"/opt/airflow/models/rf_model_{timestamp}.pkl"
    
    # zapis modelu
    joblib.dump(clf, model_path)
    print("Model zapisany")
    return model_path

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

```

Ponownie uruchomiono środowisko Airflow, aby system wykrył nowo utworzony przepływ pracy. 

```powershell
docker compose down && docker compose up
```

Po restarcie usługu nowy DAG został autmatycznie załadowany przez Apache Airflow.

![Zrzut ekranu 2026-05-31 204940.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-05-31%20204940.png)

Po uruchomieniu zadania model został wytrenowany, następnie zapisany w katalogu models pod nazwą zawierającą znacznik czasu. 

![Zrzut ekranu 2026-05-31 205205.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-05-31%20205205.png)

3. Ustal harmonogram (schedule interval), np. co 1 dzień lub co tydzień


Skonfigurowano harmonogram wykonywania zadania. Wykorzystano parametr schedule, ustawiając jego wartość na @daily, co oznacza automatyczne uruchamianie procesu trenowania raz dziennie. 



```python
    schedule="@daily",
```
Po zapisaniu zmian harmonogram został wyświetlony w interfejsie Airflow, co potwierdziło poprawną konfigurację cyklicznego uruchamiania zadania. 
![Zrzut ekranu 2026-05-31 205152.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-05-31%20205152.png)

 




### Zadanie 3: 

1. Rozbuduj istniejący DAG tak, by po wytrenowaniu nowej wersji modelu wykonać walidację (np. na zbiorze walidacyjnym/testowym) i porównać wynik ze starą wersją

Rozbudowano wcześniej utworzony przepływ pracy o mechanizm walidacji nowo wytrenowanego modelu. Po zakończeniu procesu uczenia obliczana jest wartość metryki accuracy dla nowej wersji modelu, a następnie wynik jest porównywany z modelem aktualnie znajdującym się w środowisku produkcyjnym. Każdy nowo wytrenowany model jest zapisywany w katalogu archiwalnym wraz ze znacznikiem czasu, co umożliwia przechowywanie historii kolejnych wersji modelu i ich późniejszą analizę. 

![Zrzut ekranu 2026-05-31 205619.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-05-31%20205619.png)


```python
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

```

2. Jeśli nowy model okaże się lepszy (np. wyższa accuracy w przypadku klasyfikacji) – podmień model w środowisku produkcyjnym (np. skopiuj go do folderu models/production/). Jeśli nie – zachowaj go tylko jako archiwalny;

Zaimplementowano mechanizm automatycznej selekcji modeli. Jeżeli nowo wytrenowany model osiągnie wyższą wartość metryki accuracy niż model produkcyjny to zostaje on skopiowany do katalogu `models/production` i staje się nową wersją produkcyjną modelu. W przypadku kiedy wynik nowego modelu jest gorszy lub równy wynikowi aktualnej wersji produkcyjnej, nowy model zostaje zachowany wyłącznie w katalogu archiwalnym. Po wykonaniu zadania w interfejsie można obserwować kolejne uruchomienia procesu trenowania oraz ich zakończenia. 

![Zrzut ekranu 2026-05-31 211506.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-05-31%20211506.png)

Oba modele osiągnęły taką samą wartość accuracy, dlatego nowa wersja nie została wdrożona do środowiska produkcyjnego. 


![Zrzut ekranu 2026-05-31 211458.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-05-31%20211458.png)


## 3. Wnioski
* W ramach ćwiczenia skonfigurowano środowisko Apache AirFlow oraz przygotowano własny przepływ pracy odpowiedzialny za automatyczne re-trenowanie modelu ML.
* Poznano sposób definiowania DAG-ów, harmonogramowania zadań oraz monitorowania ich wykonania za pomocą interfejsu Airflow.
* Proces umożliwiał automatyczne pobieranie danych, trenowanie modelu, ocenę jego jakości oraz zapisywanie kolejnych wersji modelu z wykorzystaniem wersjonowania. Zaimplementowano mechanizm porównywania nowego modelu z aktualnie wykorzystywaną wersją produkcyjną.
* Ćwiczenie pokazało, że Apache Airflow może skutecznie wspierać autmatyzację procesów MLOps, upraszaczają zarządzanie cyklem modeli ML oraz ograniczając konieczność ręcznego wykonywania powtarzalnych operacji. 
