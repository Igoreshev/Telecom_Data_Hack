для запуска создай файл .env c параметрами ниже:

POSTGRES_USER=telecom_user

POSTGRES_PASSWORD=telecom_pass

POSTGRES_DB=telecom_dwh

POSTGRES_PORT=5432

запуск докера: 
docker compose up -d --build

Airflow UI: http://localhost:8080, логин и пароль : admin / admin

PostgreSQL: localhost:5432, БД telecom_dwh, пользователь telecom_user, пароль telecom_pass

уже созданы два дага 

telecom_raw_load_dag - инициализация raw и загрузка 4 файлов 

telecom_silver_dq_dag - чистит данные в silver и отправляет плохое в quarantine (у нас 8 проверок которые записываются в quarantine.dq_checks_results)

telecom_gold_marts_dag - сбор двух аналитических витрин в gold. Запускается после успешных этапов Silver; его результат проверяется отдельно в Airflow. Подробности и порядок запуска: [docs/gold.md](docs/gold.md).

Прошу делать через отдельные ветки, main не трогаем
