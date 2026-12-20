#!/bin/sh
# Exercise a disposable server and local-only certificate authority.
set -eu
cd "$(dirname "$0")/.."
umask 077
root=$(mktemp -d)
container=
cleanup() {
    if [ -n "$container" ]; then docker rm --force "$container" >/dev/null; fi
    rm -rf "$root"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=fixture-ca \
    -keyout "$root/ca.key" -out "$root/ca.crt" 2>/dev/null
for name in localhost reader_cert; do
    openssl req -newkey rsa:2048 -nodes -subj "/CN=$name" \
        -keyout "$root/$name.key" -out "$root/$name.csr" 2>/dev/null
    printf 'subjectAltName=DNS:%s\n' "$name" > "$root/ext"
    openssl x509 -req -days 1 -in "$root/$name.csr" -CA "$root/ca.crt" \
        -CAkey "$root/ca.key" -CAcreateserial -extfile "$root/ext" -out "$root/$name.crt" 2>/dev/null
done
POSTGRES_PASSWORD=$(openssl rand -hex 24)
export POSTGRES_PASSWORD
container=$(docker run --detach --rm --publish 127.0.0.1::5432 --env POSTGRES_PASSWORD postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325)
port=$(docker port "$container" 5432/tcp | head -1 | cut -d: -f2)
attempt=0
until docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do
    attempt=$((attempt+1))
    if [ "$attempt" -ge 60 ]; then echo "fixture did not start" >&2; exit 1; fi
    sleep 1
done
for file in ca.crt localhost.key localhost.crt; do
    docker cp "$root/$file" "$container:/var/lib/postgresql/data/$file"
done
docker exec "$container" sh -ec '
    cd "$PGDATA"
    chown postgres:postgres ca.crt localhost.crt localhost.key
    chmod 0600 localhost.key
    sed -i "1i hostssl all reader_cert all cert" pg_hba.conf
'
psql_fixture() {
    docker exec -i "$container" psql -X -q -v ON_ERROR_STOP=1 -U postgres
}
pw=$(openssl rand -hex 24)
psql_fixture <<SQL
ALTER SYSTEM SET ssl = on;
ALTER SYSTEM SET ssl_cert_file = 'localhost.crt';
ALTER SYSTEM SET ssl_key_file = 'localhost.key';
ALTER SYSTEM SET ssl_ca_file = 'ca.crt';
SELECT pg_reload_conf();
CREATE ROLE reader_cert LOGIN;
CREATE ROLE reader_pw LOGIN PASSWORD '$pw';
CREATE SCHEMA retail;
CREATE TABLE retail.demo (
  id int PRIMARY KEY, label text, created timestamptz, local_time timestamp,
  sale_date date, active bool, amount numeric(12,2), rate double precision, payload bytea
);
INSERT INTO retail.demo VALUES
  (1,'hello','2000-01-01 00:00:00.123456+00','1969-12-31 23:59:59.999999','2000-01-01',true,-123.45,1.25,decode('ff00','hex')),
  (2,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);
CREATE TABLE retail.empty(id bigint);
CREATE TABLE retail.oversize(label text);
INSERT INTO retail.oversize VALUES(repeat('x',1048577));
CREATE TABLE retail.complex(id bigint, tags text[]);
CREATE VIEW retail.denied AS SELECT id FROM retail.demo;
CREATE TABLE retail.secured(id bigint);
ALTER TABLE retail.secured ENABLE ROW LEVEL SECURITY;
GRANT USAGE ON SCHEMA retail TO reader_cert,reader_pw;
GRANT SELECT ON ALL TABLES IN SCHEMA retail TO reader_cert,reader_pw;
SQL
for role in reader_cert reader_pw postgres; do
    src="$root/$role/generation"
    mkdir -p "$src"
    ln -s generation "$root/$role/..data"
    printf '%s' localhost > "$src/host"
    printf '%s' "$role" > "$src/role"
    printf '%s' postgres > "$src/database"
    printf '%s' "$port" > "$src/port"
    cp "$root/ca.crt" "$src/ca.crt"
done
cp "$root/reader_cert.crt" "$root/reader_cert/generation/tls.crt"
cp "$root/reader_cert.key" "$root/reader_cert/generation/tls.key"
printf '%s' "$pw" > "$root/reader_pw/generation/password"
printf '%s' "$POSTGRES_PASSWORD" > "$root/postgres/generation/password"
unset pw POSTGRES_PASSWORD
if [ -n "${PROKRUST_RETAIL_FIXTURE:-}" ]; then
    # Optional public dataset check. Requires Python with DuckDB.
    python3 scripts/retail.py prepare "$root"
    psql_fixture < "$root/import.sql"
fi
PROKRUST_POSTGRES_FIXTURE="$root" cargo test --locked --lib -- --ignored live_postgres --nocapture
if [ -n "${PROKRUST_RETAIL_FIXTURE:-}" ]; then
    python3 scripts/retail.py verify "$root"
fi
