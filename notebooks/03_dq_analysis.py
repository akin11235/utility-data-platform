import pandas as pd
import json

print("📊 Data Quality Analysis Dashboard")
print("="*50)

# Read DQ events
dq_events = []
with open("data/dq_events.jsonl", 'r') as f:
    for line in f:
        dq_events.append(json.loads(line))

df = pd.DataFrame(dq_events)

print(f"\n📈 Total DQ Events: {len(df)}")

# Group by severity
print("\n🔴 By Severity:")
print(df['severity'].value_counts())

print("\n📋 By Issue Type:")
print(df['issue_type'].value_counts())

# Show critical issues
critical = df[df['severity'] == 'CRITICAL']
if len(critical) > 0:
    print(f"\n🚨 CRITICAL Issues ({len(critical)}):")
    print(critical[['meter_id', 'issue_type', 'details']])

# Show warnings
warnings = df[df['severity'] == 'WARNING']
if len(warnings) > 0:
    print(f"\n⚠️  WARNING Issues ({len(warnings)}):")
    print(warnings[['meter_id', 'issue_type']].head(10))