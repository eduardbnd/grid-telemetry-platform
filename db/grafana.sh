# Grafana may read everything and change nothing.
psql -v ON_ERROR_STOP=1 -v password="$GRAFANA_PASSWORD" -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
CREATE ROLE grafana LOGIN PASSWORD :'password';
GRANT pg_read_all_data TO grafana;
ALTER ROLE grafana SET statement_timeout = '15s';
SQL
