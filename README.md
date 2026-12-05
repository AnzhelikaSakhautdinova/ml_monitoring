# ДЗ 5. Мониторинг антифрод-сервиса

## Запуск

Нужны Docker Desktop, Compose и около 8 ГБ памяти Docker. Из корня общей репы:

```bash
cd hw5
docker compose build init
docker compose up -d
docker compose ps -a
```

При отдельном репозитории команды выполняются из его корня без cd hw5.
Первый запуск обучает небольшую CPU-модель и настраивает Airflow. init и kafka-init
завершаются с кодом 0. Остальные сервисы работают постоянно.

- Grafana: http://localhost:3005 — admin / admin.
- Prometheus: http://localhost:9096 — раздел Status → Targets.
- Airflow: http://localhost:8085 — admin / admin.

Источники данных, четыре дашборда и два алерта создаются автоматически.
Настройки и JSON дашбордов написаны для этой работы и лежат в monitoring/.
Конфигурация семинара не копировалась.

## Поток и модель

stream постоянно отправляет строки примера в Kafka с новыми ID, около 5 TPS.
scorer подготавливает признаки и применяет CatBoost на CPU. writer читает scores
и сохраняет результат в PostgreSQL. Повторный transaction_id не создаёт дубль в БД.
В результате есть score, fraud_flag, model_version и измерения us_state, merch, cat_id.

Переобучение сохранено из hw3: три DAG, окно 3 месяца, два месяца train и последний
test, сравнение моделей по Average Precision. Ухудшившаяся модель не публикуется.
Начальные данные — 9000 реальных размеченных строк train.csv соревнования
[МТС](https://www.kaggle.com/competitions/teta-ml-1-2025/data), январь–март 2020,
по 3000 на месяц с seed=42. Будущие месяцы имитируются сдвигом дат.
Пример потока из hw1 взят из [референса](https://github.com/chega8/mts25_mlops_hw2_real_time_fraud_detection).

## Метрики и дашборды

Prometheus опрашивает scorer:9101, writer:9102 и node-exporter:9100 каждую секунду.
Суффикс _total добавляется Prometheus-клиентом к счётчикам, _bucket/_sum/_count — к гистограммам.

| Метрики | Назначение и дашборд |
|---|---|
| fraud_processed_total | Обработанные и отправленные скоры; 1 · Scoring |
| fraud_processing_seconds | Препроцессинг, inference и доставка Kafka; 1 · Scoring |
| fraud_score | Гистограмма скоров во времени; 1 · Scoring |
| fraud_flagged_total | Число флагов, из rate вычисляется доля фрода; 1 · Scoring |
| fraud_model_loads_total{version} | Успешная загрузка модели, метка версии; 1 · Scoring |
| fraud_last_processed_timestamp | Время последней обработки, контроль остановки потока |
| fraud_uncertain_total | Скоры 0.4–0.6, доля неопределённых решений; 1 · Scoring |
| writer_scores_total, writer_fraud_total | Уникальные подтверждённые записи и фрод; 2 · PostgreSQL writer |
| writer_insert_seconds, writer_score | Время commit и гистограмма записанных скоров; 2 · PostgreSQL writer |
| node_cpu_seconds_total, node_memory_*, node_network_*, node_disk_*, node_filesystem_* | CPU, память, сеть, диск; 3 · System |

Дополнительная собственная метрика fraud_uncertain_total отсутствует в семинарском
scorer. Она показывает долю пограничных решений, потенциальную нагрузку на ручную
проверку. В метриках нет меток каждого мерчанта, чтобы не увеличивать cardinality.

На Mac Node Exporter показывает Linux-среду Docker, не физический macOS.
Сеть относится к сетевому пространству контейнера экспортера.

4 · Business filters использует PostgreSQL и фильтры state/merchant:
плотность скоров по интервалам 0.1 и TPS сохранённых результатов по секундам.
Дополнительно: доля фрода по cat_id в последних 1000 записей и top-10 мерчантов
по числу флагов — список приоритетов для расследования. Доли здесь в процентах.
В дашборде записи есть таблица количества скоров и доли фрода по версии модели.
Источник Grafana имеет отдельную роль PostgreSQL только с правом SELECT.

## Смена версии

В Airflow запустить supply_labeled_month, затем retrain_fraud_model.
После принятия кандидата scorer подхватывает модель на следующем сообщении без
перезапуска. В 1 · Scoring появится аннотация Model с версией и линия на панели
активации на 30 секунд. Если кандидат отклонён, отметки новой версии не будет.
Графики обновляются раз в 5 секунд; сохранённая история доступна при расширении времени.

## Алерты

Grafana → Alerting → Alert rules, папка Fraud monitoring:

- No transactions for 45 seconds: время после последней обработки >45 с в течение 10 с.
  Проверка: `docker compose stop stream`, подождать 70–90 с, затем `docker compose start stream`.
- Fraud fraction over 20 percent: доля флагов за 30 с >0.2 в течение 10 с.
  Проверка: `docker compose exec -T airflow python -m scripts.provoke_fraud --seconds 75`.
  Скрипт отправляет настоящие транзакции, которые текущая модель помечает как фрод;
  готовые скоры не подставляются. Обычный поток продолжает работать.

Доставка уведомлений не настраивается, состояния видны в Alerting.

## Проверки и остановка

```bash
docker compose exec -T airflow python -m unittest discover -s tests -v
docker compose exec -T airflow python -m scripts.check_system
docker compose exec -T airflow python -m scripts.check_monitoring
docker compose cp airflow:/opt/project/runtime/reports/. reports/
docker compose logs --tail=100 scorer writer grafana prometheus
docker compose down
```

Тесты модели и DAG проверяют переобучение; check_monitoring проверяет рост счётчика,
три доступных target, четыре дашборда и SQL-панели с фильтрами через Grafana.
Проверки алертов изменяют поток только на время теста, после них нужно вернуть stream.
Фактические результаты фиксируются в reports/. Наличие скриптов не означает их успешный запуск.

Данные сохраняются в томах. down -v удаляет все данные только hw5.
Учётные данные предназначены для локального стенда. Для сдачи нужен публичный
репозиторий с этим README, кодом и конфигурацией; публикация выполняется отдельно.

## Результаты проверки

5 декабря 2026 года на Mac arm64 прошли 8 тестов и сквозной запуск DAG.
Prometheus видит все три target. На живом потоке счётчик вырос с 10 398 до 10 423
за 5 секунд; в момент проверки PostgreSQL содержал 10 579 результатов.
Четыре дашборда и SQL-панели проверены через API Grafana, фильтры TX и конкретного
мерчанта — также через интерфейс. TPS показывает нули в секунды без выбранных операций.
Оба алерта достигли Firing и затем вернулись в Normal. Обычный поток восстановлен.
В Prometheus зафиксированы четыре версии модели и отметки активации, перезапусков scorer — 0.
Последний ручной DAG корректно отклонил ухудшившегося кандидата; предыдущие принятые
версии видны в model_reload_check.json.

[Общий отчёт](reports/verification.json) · [Мониторинг](reports/monitoring_check.json) ·
[Алерты](reports/alerts_check.json) · [Загрузки моделей](reports/model_reload_check.json)

![Скоринг живого потока](reports/scoring.jpg)

![Фильтры штата и мерчанта](reports/business_filters.jpg)

Автоматическая проверка алертов с ноутбука:

```bash
python3 scripts/check_alerts_host.py
```

Скрипт временно останавливает stream, восстанавливает его и добавляет высокоскоринговый
поток на 90 секунд. Проверяет Firing/Normal через API Grafana. Потребуется несколько минут.
