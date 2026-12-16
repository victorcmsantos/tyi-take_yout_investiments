#!/usr/bin/env bash
# Copia diária do banco do CasalInvest para o HD externo de 1 TB do vivobook.
# Roda pelo crontab do usuário victor no vivobook (sem sudo):
#   30 3 * * * /home/victor/bin/backup-externo.sh >> /home/victor/backup-externo.log 2>&1
#
# O que faz:
#   1. Tira um snapshot consistente do investments.db (sqlite3 .backup, dentro do
#      container backend, porque o banco está em WAL e em uso).
#   2. Comprime com zstd e grava em $DEST/diario/ (mantém $KEEP_DAYS dias).
#   3. Espelha a pasta de backups do app em $DEST/app/ sem apagar nada lá
#      (o app só guarda 30; aqui ficam todos).
set -euo pipefail

MOUNT=/mnt/hd1t
DEST="$MOUNT/files/Backups/CasalInvest"
APP_VOL=/srv/tyi-take_yout_investiments/app_vol
KEEP_DAYS=90
TMP_NAME=".externo_tmp.sqlite3"

exec 9>/tmp/backup-externo.lock
flock -n 9 || { echo "$(date -Is) já está rodando"; exit 0; }

# Se o HD não estiver montado, não grava nada (senão encheria o disco do sistema).
if ! mountpoint -q "$MOUNT"; then
  echo "$(date -Is) ERRO: $MOUNT não está montado"
  exit 1
fi

mkdir -p "$DEST/diario" "$DEST/app"
stamp=$(date +%Y%m%d_%H%M%S)

cleanup() { docker exec backend rm -f "/app_vol/backups/$TMP_NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

docker exec backend python3 -c "
import sqlite3
src = sqlite3.connect('/app_vol/investments.db', timeout=60)
dst = sqlite3.connect('/app_vol/backups/$TMP_NAME')
src.backup(dst)
ok = dst.execute('PRAGMA quick_check').fetchone()[0]
dst.close(); src.close()
assert ok == 'ok', ok
"

out="$DEST/diario/investments_${stamp}.sqlite3.zst"
zstd -q -T0 -10 "$APP_VOL/backups/$TMP_NAME" -o "$out.part"
mv "$out.part" "$out"

rsync -a --ignore-existing --exclude "$TMP_NAME" "$APP_VOL/backups/" "$DEST/app/"

find "$DEST/diario" -name 'investments_*.sqlite3.zst' -mtime +"$KEEP_DAYS" -delete

echo "$(date -Is) ok $(du -h "$out" | cut -f1) $out"
