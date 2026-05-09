#!/bin/bash

# Wait for JobManager to be reachable
echo "Waiting for JobManager..."
while ! nc -z $FLINK_JOBMANAGER_HOST $FLINK_JOBMANAGER_PORT; do
  sleep 2
done
echo "JobManager is ready."

# Wait a bit more to let the Flink cluster fully stabilize
sleep 10

# Submit the PyFlink job
echo "Submitting PyFlink job..."
flink run -m $FLINK_JOBMANAGER_HOST:$FLINK_JOBMANAGER_PORT -py feature_pipeline.py
