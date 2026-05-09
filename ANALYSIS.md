# Batch vs. Streaming Divergence and Late Event Handling

## Late Event Handling
This pipeline handles late events by employing Flink's `WatermarkStrategy`. We configured the watermarks to tolerate out-of-orderness of up to 30 seconds. This means events arriving with timestamps up to 30 seconds older than the maximum observed event time will still be processed within their respective event-time windows.
Events delayed by more than 30 seconds (such as the simulated 35-90 seconds delayed events from the producer) are dropped, which is standard practice to prevent unbounded memory usage in stateful window operations.

## Batch vs. Streaming Divergence
When comparing the features computed in this real-time pipeline to an identical batch pipeline running on static data, a small divergence is expected for the following reasons:
1. **Dropped Late Events:** Batch systems process all historical data and do not typically drop events due to artificial lateness constraints. Streaming systems with bounded watermarks must drop exceedingly late events.
2. **Window Triggers:** Real-time pipelines emit updates on window completion (or early triggers), while batch queries represent a single point-in-time snapshot of the data.
3. **Event Time Skew:** If the producer clock and the actual message timestamps are misaligned or subject to high network latency, elements might fall into different time windows in streaming vs. when the data is persisted and queried via batch.
