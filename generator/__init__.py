"""Synthetic e-commerce source-data generator (task 1.7).

Plays 45 days of app activity and emits per-day change sets (inserts, updates,
deletes) for the tables owned by Aurora PostgreSQL, RDS MySQL and DynamoDB, plus
Kafka funnel events. Task 1.7 only ships the local Parquet dry-run writer.
"""
