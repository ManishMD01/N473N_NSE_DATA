#!/usr/bin/env bash
# Setup script for NSE real-time pipeline on a new system.
# Usage:
#   ./scripts/setup.sh [SOURCE_DATA_DIR] [MYSQL_ROOT_PASSWORD]
# If SOURCE_DATA_DIR is given, its contents (CSVs, Parquets, .compacted, nse.duckdb)
# are copied into ./data without overwriting existing files.
# If MYSQL_ROOT_PASSWORD is given, it is used to configure MySQL (default: root).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_DIR"

MYSQL_ROOT_PW="${2:-root}"
MYSQL_USER="airflow"
MYSQL_DB="airflow"
MYSQL_PW="airflow"
VENV_DIR="${VENV_DIR:-$PROJECT_DIR/venv}"
AIRFLOW_HOME="${AIRFLOW_HOME:-$VENV_DIR/Airflow}"
AIRFLOW_CFG="$AIRFLOW_HOME/airflow.cfg"

echo "=== NSE real-time pipeline setup ==="
echo "Project: $PROJECT_DIR"

# 1. Python version check
PYTHON_BIN="${PYTHON:-python3}"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
    echo "ERROR: Python executable not found: $PYTHON_BIN" >&2
    exit 1
fi
PY_VERSION=$("$PYTHON_BIN" -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')

# 2. Virtual environment
if [ -x "$VENV_DIR/bin/python" ]; then
    VENV_VERSION=$("$VENV_DIR/bin/python" -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
    if [ -n "${PYTHON:-}" ] && [ "$VENV_VERSION" != "$PY_VERSION" ]; then
        if ! "$PYTHON_BIN" -c 'import sys; raise SystemExit(sys.version_info < (3, 11))'; then
            echo "ERROR: Python 3.11 or newer is required; $PYTHON_BIN is Python $PY_VERSION" >&2
            exit 1
        fi
        echo "Recreating virtualenv with Python $PY_VERSION (preserving $AIRFLOW_HOME)"
        "$PYTHON_BIN" -m venv --upgrade "$VENV_DIR"
        ln -sf "python$PY_VERSION" "$VENV_DIR/bin/python3"
        ln -sf python3 "$VENV_DIR/bin/python"
        VENV_VERSION="$PY_VERSION"
    elif [ "${VENV_VERSION%%.*}" -lt 3 ] || { [ "${VENV_VERSION%%.*}" -eq 3 ] && [ "${VENV_VERSION#*.}" -lt 11 ]; }; then
        echo "ERROR: Existing virtualenv uses Python $VENV_VERSION; Python 3.11 or newer is required." >&2
        echo "Rerun with PYTHON=python3.12 (or another installed Python 3.11+) to recreate it." >&2
        exit 1
    fi
else
    if ! "$PYTHON_BIN" -c 'import sys; raise SystemExit(sys.version_info < (3, 11))'; then
        echo "ERROR: Python 3.11 or newer is required; $PYTHON_BIN is Python $PY_VERSION" >&2
        exit 1
    fi
    "$PYTHON_BIN" -m venv "$VENV_DIR"
    echo "Created $VENV_DIR"
    VENV_VERSION="$PY_VERSION"
fi
echo "Python $VENV_VERSION virtualenv detected"
VENV_PYTHON="$VENV_DIR/bin/python$VENV_VERSION"
if [ ! -x "$VENV_PYTHON" ]; then
    echo "ERROR: Virtualenv interpreter not found: $VENV_PYTHON" >&2
    exit 1
fi
source "$VENV_DIR/bin/activate"

run_privileged() {
    if [ "$(id -u)" -eq 0 ]; then
        "$@"
    elif command -v sudo >/dev/null 2>&1; then
        sudo "$@"
    else
        return 127
    fi
}

# 3. Dependencies (pipeline core)
"$VENV_PYTHON" -m pip install --upgrade pip
"$VENV_PYTHON" -m pip install -r requirements.txt
echo "Dependencies installed"

# 3b. Install MySQL client dev headers (needed for mysqlclient Python package)
if [ "$(id -u)" -eq 0 ] || command -v sudo >/dev/null 2>&1; then
    if command -v apt-get >/dev/null 2>&1; then
        run_privileged apt-get install -y default-libmysqlclient-dev build-essential 2>/dev/null || \
        run_privileged apt-get install -y libmysqlclient-dev build-essential 2>/dev/null || true
    elif command -v yum >/dev/null 2>&1; then
        run_privileged yum install -y mysql-devel gcc 2>/dev/null || true
    elif command -v dnf >/dev/null 2>&1; then
        run_privileged dnf install -y mysql-devel gcc 2>/dev/null || true
    fi
else
    echo "WARNING: sudo unavailable; skipping optional MySQL client headers. Airflow will use SQLite."
fi

# 3c. Install Airflow; MySQL support is optional
"$VENV_PYTHON" -m pip install apache-airflow
MYSQLCLIENT_READY=0
"$VENV_PYTHON" -m pip install mysqlclient 2>/dev/null || {
    echo "WARNING: mysqlclient failed to build (needs MySQL client dev headers). Airflow will use SQLite by default."
}
if "$VENV_PYTHON" -c 'import MySQLdb' >/dev/null 2>&1; then
    MYSQLCLIENT_READY=1
fi
echo "Airflow installed"

# 4. Directories
mkdir -p data logs "$AIRFLOW_HOME/dags"
echo "Created data/, logs/, $AIRFLOW_HOME/dags/"

# 5. Copy DAGs into Airflow/dags
cp dags/*.py "$AIRFLOW_HOME/dags/"
echo "Copied DAGs to $AIRFLOW_HOME/dags/"

# 6. Migrate data if source provided
SOURCE="${1:-}"
if [ -n "$SOURCE" ]; then
    if [ ! -d "$SOURCE" ]; then
        echo "ERROR: source data dir not found: $SOURCE" >&2
        exit 1
    fi
    echo "Migrating data from $SOURCE ..."
    "$VENV_PYTHON" src/migrate_data.py --source "$SOURCE" --target "$PROJECT_DIR/data"
fi

# 7. Install MySQL server if possible; SQLite is the no-privilege fallback
MYSQL_ADMIN=0
if [ "$(id -u)" -eq 0 ] || command -v sudo >/dev/null 2>&1; then
    MYSQL_ADMIN=1
fi

if ! command -v mysqld >/dev/null 2>&1; then
    if [ "$MYSQL_ADMIN" = "1" ]; then
        echo "Installing MySQL server..."
        if command -v apt-get >/dev/null 2>&1; then
            run_privileged apt-get update -y || true
            run_privileged apt-get install -y mysql-server || echo "WARNING: MySQL server installation failed." >&2
        elif command -v yum >/dev/null 2>&1; then
            run_privileged yum install -y mysql-server || echo "WARNING: MySQL server installation failed." >&2
        elif command -v dnf >/dev/null 2>&1; then
            run_privileged dnf install -y mysql-server || echo "WARNING: MySQL server installation failed." >&2
        else
            echo "WARNING: No supported package manager found. Please install MySQL server manually." >&2
        fi
    else
        echo "WARNING: sudo unavailable; skipping MySQL server installation and using SQLite." >&2
    fi
else
    echo "MySQL server already installed"
fi

# 8. Start and enable MySQL service (fallback for systems without systemd, e.g. containers)
MYSQL_READY=0
if [ "$MYSQL_ADMIN" = "1" ] && [ "$MYSQLCLIENT_READY" = "1" ] && command -v mysqld >/dev/null 2>&1; then
    echo "Starting MySQL service..."
    run_privileged service mysql start 2>/dev/null || \
    run_privileged systemctl start mysql 2>/dev/null || \
    run_privileged mysqld_safe --skip-networking=0 >/dev/null 2>&1 &
    sleep 3

    for i in $(seq 1 30); do
        if run_privileged mysqladmin ping --silent 2>/dev/null; then
            MYSQL_READY=1
            echo "MySQL is ready"
            break
        fi
        echo "Waiting for MySQL... ($i/30)"
        sleep 2
    done
fi

if [ "$MYSQL_READY" != "1" ]; then
    echo "WARNING: MySQL did not become ready. Falling back to SQLite metadata DB." >&2
fi

# 9. Create airflow database and user (root via sudo socket auth)
if [ "$MYSQL_READY" = "1" ]; then
    echo "Creating MySQL database '$MYSQL_DB' and user '$MYSQL_USER'..."
    run_privileged mysql -e "
CREATE DATABASE IF NOT EXISTS \`$MYSQL_DB\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS '$MYSQL_USER'@'%' IDENTIFIED BY '$MYSQL_PW';
GRANT ALL PRIVILEGES ON \`$MYSQL_DB\`.* TO '$MYSQL_USER'@'%';
FLUSH PRIVILEGES;
" 2>/dev/null || echo "WARNING: Could not configure MySQL. Run manually."
fi

# 11. Initialize Airflow config (Airflow 3 auto-creates airflow.cfg on first command;
#      `config init` was removed in 3.x, so trigger creation with a no-op command)
export AIRFLOW_HOME
export AIRFLOW_CFG="$AIRFLOW_HOME/airflow.cfg"
airflow config list >/dev/null 2>&1 || airflow db migrate --help >/dev/null 2>&1 || true

# 12. Configure sql_alchemy_conn: MySQL only if ready, else SQLite
if [ -f "$AIRFLOW_CFG" ]; then
    if [ "$MYSQL_READY" = "1" ]; then
        "$VENV_PYTHON" - <<'PY'
import configparser
from pathlib import Path
import os
cfg_path = Path(os.environ["AIRFLOW_CFG"])
cfg = configparser.ConfigParser()
cfg.read(cfg_path)
cfg["database"]["sql_alchemy_conn"] = "mysql+mysqldb://airflow:airflow@127.0.0.1:3306/airflow"
with cfg_path.open("w") as fh:
    cfg.write(fh)
print(f"Set sql_alchemy_conn to MySQL in {cfg_path}")
PY
    else
        "$VENV_PYTHON" - <<'PY'
import configparser
from pathlib import Path
import os
cfg_path = Path(os.environ["AIRFLOW_CFG"])
cfg = configparser.ConfigParser()
cfg.read(cfg_path)
cfg["database"]["sql_alchemy_conn"] = "sqlite:///" + str(Path(os.environ["AIRFLOW_HOME"]) / "airflow.db")
with cfg_path.open("w") as fh:
    cfg.write(fh)
print(f"WARNING: MySQL not ready; fell back to SQLite metadata DB in {cfg_path}")
PY
    fi
else
    echo "WARNING: airflow.cfg not found at $AIRFLOW_CFG. Run any 'airflow' command to create it, then set [database] sql_alchemy_conn."
fi

# 13. Initialize Airflow metadata DB
echo "Initializing Airflow metadata database (may take a minute)..."
airflow db migrate 2>/dev/null || echo "WARNING: airflow db migrate failed. Run manually after MySQL is ready."

# 14. Verify (config.py is at project root; src/ modules imported via PYTHONPATH)
PYTHONPATH="$PROJECT_DIR" "$VENV_PYTHON" -c "import config; from src import fetcher, storage, market_calendar, db; print('Import OK')"
PYTHONPATH="$PROJECT_DIR" "$VENV_PYTHON" -c "from src import db; db.ensure_table(); db.ensure_fundamentals_table(); db.ensure_market_depth_table(); print('DuckDB schema ready (ohlcv, stock_fundamentals, market_depth)'); print('DuckDB rows:', db.row_count())"

echo "=== Setup complete ==="
echo "Metadata DB: $(grep '^sql_alchemy_conn' "$AIRFLOW_CFG" | head -1 | cut -d= -f2- | xargs)"
echo "Run: source $VENV_DIR/bin/activate && AIRFLOW_HOME=\"$AIRFLOW_HOME\" airflow standalone"
echo "DAGs are in $AIRFLOW_HOME/dags/"
