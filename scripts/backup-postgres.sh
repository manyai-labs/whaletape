#!/usr/bin/env bash
# Automated PostgreSQL backup & restore for WhaleTape / tradoor.
# Supports both Docker Compose (`tradoor-postgres`) and direct `DATABASE_URL`.
#
# Usage:
#   ./scripts/backup-postgres.sh                   # create compressed backup & prune old ones
#   ./scripts/backup-postgres.sh --restore <file>  # restore from a .sql.gz backup (destructive)
set -euo pipefail

BACKUP_DIR="${TRADOOR_BACKUP_DIR:-/var/backups/tradoor}"
KEEP_DAYS="${TRADOOR_BACKUP_KEEP_DAYS:-14}"
CONTAINER="${TRADOOR_PG_CONTAINER:-tradoor-postgres}"
PG_USER="${POSTGRES_USER:-tradoor}"
PG_DB="${POSTGRES_DB:-tradoor}"

if [[ "${1:-}" == "--restore" ]]; then
  FILE="${2:-}"
  if [[ -z "$FILE" || ! -f "$FILE" ]]; then
    echo "Usage: $0 --restore <backup.sql.gz>" >&2
    exit 2
  fi
  if [[ "${TRADOOR_RESTORE_CONFIRM:-}" != "YES" ]]; then
    echo "Refusing destructive restore without TRADOOR_RESTORE_CONFIRM=YES" >&2
    exit 3
  fi
  gzip -t "$FILE"
  echo "Restoring $FILE into $PG_DB..."
  if [[ -n "${DATABASE_URL:-}" ]]; then
    gunzip -c "$FILE" | psql "$DATABASE_URL" --set ON_ERROR_STOP=1
  else
    gunzip -c "$FILE" | docker exec -i "$CONTAINER" psql -U "$PG_USER" -d "$PG_DB" --set ON_ERROR_STOP=1
  fi
  echo "Restore completed."
  exit 0
fi

mkdir -p "$BACKUP_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="$BACKUP_DIR/tradoor-${STAMP}.sql.gz"
TMP="${OUT}.tmp"

if [[ -n "${DATABASE_URL:-}" ]]; then
  pg_dump --no-owner --no-privileges --clean --if-exists "$DATABASE_URL" | gzip -9 > "$TMP"
else
  docker exec "$CONTAINER" pg_dump -U "$PG_USER" -d "$PG_DB" --no-owner --no-privileges --clean --if-exists | gzip -9 > "$TMP"
fi

gzip -t "$TMP"
mv "$TMP" "$OUT"
chmod 600 "$OUT"
echo "Backup written: $OUT ($(du -h "$OUT" | cut -f1))"

if [[ "$KEEP_DAYS" =~ ^[0-9]+$ ]] && (( KEEP_DAYS > 0 )); then
  find "$BACKUP_DIR" -maxdepth 1 -type f -name 'tradoor-*.sql.gz' -mtime +"$KEEP_DAYS" -delete
fi
