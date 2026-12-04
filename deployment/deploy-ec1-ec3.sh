#!/usr/bin/env bash
set -euo pipefail

source "$HOME/IdeaProjects/AssignmentOne/deployment/cluster.env"

KEY="$SSH_KEY"
PROJECT="$PROJECT_ROOT/server-v2"
WAR="server-v2-1.0-SNAPSHOT.war"

SSH_OPTS=(-i "$KEY" -o BatchMode=yes -o ConnectTimeout=10)

# Validate local files
[[ -r "$KEY" ]] || {
    echo "ERROR: SSH key not found: $KEY" >&2
    exit 1
}

[[ -f "$PROJECT/pom.xml" ]] || {
    echo "ERROR: pom.xml not found: $PROJECT/pom.xml" >&2
    exit 1
}

# Build WAR
echo "Building server-v2..."
cd "$PROJECT"
mvn clean package -DskipTests

[[ -s "target/$WAR" ]] || {
    echo "ERROR: WAR not found: target/$WAR" >&2
    exit 1
}

# Deploy to EC1 and EC3 sequentially
for IP in "${SERVERS[@]}"; do
    echo "========================================"
    echo "Deploying to $IP..."
    echo "========================================"

    echo "[1/5] Uploading WAR..."

    scp "${SSH_OPTS[@]}" "target/$WAR" \
        "ec2-user@$IP:/home/ec2-user/"

    ssh "${SSH_OPTS[@]}" "ec2-user@$IP" <<'EOF'
set -euo pipefail

SERVICE="skitrak-tomcat.service"
TOMCAT_DIR="/opt/tomcat9"
APP_DIR="$TOMCAT_DIR/webapps/ski-servlet"
APP_WAR="$TOMCAT_DIR/webapps/ski-servlet.war"
BACKUP="$TOMCAT_DIR/ski-servlet.war.backup"
NEW_WAR="$HOME/server-v2-1.0-SNAPSHOT.war"

[[ -s "$NEW_WAR" ]] || {
    echo "ERROR: Uploaded WAR not found" >&2
    exit 1
}

sudo -n systemctl stop "$SERVICE"

if [[ -f "$APP_WAR" ]]; then
    sudo -n cp -p "$APP_WAR" "$BACKUP"
    echo "Backup created: $BACKUP"
else
    echo "No existing WAR to back up."
fi

sudo -n rm -rf "$APP_DIR"
sudo -n rm -f "$APP_WAR"
sudo -n cp "$NEW_WAR" "$APP_WAR"

sudo -n systemctl start "$SERVICE"

sleep 5

if ! sudo -n systemctl is-active --quiet "$SERVICE"; then
    echo "ERROR: Tomcat failed to start." >&2
    sudo -n journalctl -u "$SERVICE" -n 50 --no-pager
    exit 1
fi

sudo -n systemctl status "$SERVICE" --no-pager

echo "Recent Tomcat logs:"
sudo -n journalctl -u "$SERVICE" -n 20 --no-pager -o cat
EOF

    echo "Deployment completed for $IP"
    echo
done

echo "========================================"
echo "All server deployments completed."
echo "========================================"
echo "IMPORTANT: Verify both ALB targets are Healthy."
echo "Do not start the benchmark until both targets are ready."