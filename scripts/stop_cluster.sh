#!/usr/bin/env bash
pkill -f "node.jar" 2>/dev/null && echo "Stopped all nodes" || echo "No nodes running"
