## pipeline

### docs
- structure of the application.conf (idle and total unit = seconds)
- bronze record: payload as-id from the mqtt message + topic, batch ID (something we'll get from Airflow), ts received at (millis, UTC)
- duplicates created when the insert into bronze takes too long (wait time is of 5s, then there's no ack)

### TODOS
- get the path of the CA crt from Airflow, it's hard-coded right now
- set max_active_runs=1 on the DAG, it should be forced to wait