#!/usr/bin/env bash
set -euo pipefail

echo "Airflow 3 uses Simple Auth Manager; the 'leon' admin user is configured by Compose."
echo "The generated password is stored in the persistent airflow-home volume."
echo
PASSWORD_FILE=/home/airflow/simple_auth_manager_passwords.json
if docker compose -f docker-compose.airflow.yml exec -T airflow-api-server test -f "$PASSWORD_FILE"; then
  echo "Stored credentials file:"
  docker compose -f docker-compose.airflow.yml exec -T airflow-api-server cat "$PASSWORD_FILE"
else
  echo "No stored password file yet; recent API-server messages:"
  docker compose -f docker-compose.airflow.yml logs --tail=100 airflow-api-server 2>&1 \
    | grep -E "Password for user 'leon'|simple auth|leon" \
    | tail -10 || true
fi
echo
echo "If no password is shown, restart the API server and inspect its logs:"
echo "  docker compose -f docker-compose.airflow.yml restart airflow-api-server"
echo "  docker compose -f docker-compose.airflow.yml logs -f airflow-api-server"
