# MLOps Подюков Иван - ДЗ5

## Краткое описание

Проект демонстрирует пример **пайплайна переобучения ML-модели (ThresholdModel)** в Apache Airflow с последующим **уведомлением о деплое новой версии модели**.

Пайплайн разворачивается **целиком в Docker** и включает:

* Apache Airflow (webserver + scheduler)
* DAG переобучения модели
* Уведомление о деплое (Telegram или консоль)

---

## Структура проекта

```
ml_retrain_pipeline/
│
├── dags/
│   └── ml_retrain_pipeline.py   # DAG переобучения модели
│
├── models/
│   └── threshold_model.py       # Простая ThresholdModel
│
├── docker-compose.yml            # Запуск Airflow
├── requirements.txt              # Python-зависимости
└── README.md
```

---

## Описание DAG

DAG `ml_retrain_pipeline` состоит из следующих шагов:

1. **train_model** — обучение ThresholdModel
2. **evaluate_model** — проверка качества модели
3. **deploy_model** — деплой новой версии модели
4. **notify_success** — уведомление о деплое (Telegram или Email)

Зависимости задач:

```
train_model → evaluate_model → deploy_model → notify_success
```

Версия модели передаётся через переменную окружения `MODEL_VERSION`.

---

## Уведомления

Способ уведомления определяется переменной окружения (.env):

* `NOTIFY_METHOD=telegram`
* `NOTIFY_METHOD=print` (по умолчанию)

### Telegram

Для Telegram-уведомлений необходимо создать бота и указать (в .env):

* `TELEGRAM_BOT_TOKEN`
* `TELEGRAM_CHAT_ID`

---

## Запуск проекта

### 1. Подготовка `.env`

Создайте файл `.env` в корне проекта:

```env
MODEL_VERSION=v1.0.0
NOTIFY_METHOD=telegram
TELEGRAM_BOT_TOKEN=your_token_here
TELEGRAM_CHAT_ID=your_chat_id_here
```

---

### 2. Запуск Airflow

```bash
docker-compose up -d
```

При первом запуске автоматически выполняется:

```bash
airflow db init
airflow users create
```

---

### 3. Доступ к Airflow UI

* URL: [http://localhost:8080](http://localhost:8080)
* Логин: `admin`
* Пароль: `admin`

---

## Проверка работы

1. Открыть Airflow UI
2. Запустить DAG `ml_retrain_pipeline` вручную
3. Все задачи должны выполниться успешно
