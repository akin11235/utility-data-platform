from datetime import datetime
import json

class DQLogger:
    def __init__(self, log_path="data/dq_events.jsonl"):
        self.log_path = log_path
    
    def log(self, meter_id, issue_type, severity, details=None):
        """
        Log a data quality event
        
        severity: CRITICAL, WARNING, INFO
        """
        event = {
            "timestamp": datetime.now().isoformat(),
            "meter_id": meter_id,
            "issue_type": issue_type,
            "severity": severity,
            "details": details or {}
        }
        
        with open(self.log_path, 'a') as f:
            f.write(json.dumps(event) + '\n')
        
        # Print critical issues immediately
        if severity == "CRITICAL":
            print(f"🚨 CRITICAL DQ: {meter_id} - {issue_type}")
        elif severity == "WARNING":
            print(f"⚠️  WARNING: {meter_id} - {issue_type}")