#!/bin/bash
cd "$(dirname "$0")"

echo "==============================================="
echo "  AI BUBBLE DASHBOARD LAUNCHER"
echo "==============================================="
echo ""
echo "Fetching latest SEC data..."
python3 fetch_sec_data.py --user-agent "Artem Gaufler arnold.gaufler@gmail.com" --out-dir ./data
echo ""
echo "Data refreshed. Opening dashboard in Chrome..."
echo ""

# Start server in background so this window can be closed later
open -a "Google Chrome" "http://localhost:8000/ai-infrastructure-bubble-monitor.html"

echo "Server running at http://localhost:8000"
echo "Close this Terminal window to stop the server."
echo "==============================================="
python3 -m http.server 8000
