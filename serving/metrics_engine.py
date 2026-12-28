from dataclasses import dataclass

@dataclass
class TrafficMetrics:
    speed_ratio: float
    congestion_index: float
    predicted_congestion: float
    delay_seconds: int
    traffic_state: str
    bottleneck_score: float

def compute_traffic_metrics(
    current_speed_kmh: float,
    free_flow_speed_kmh: float,
    length_km: float,
    peak_factor: float = 1.0,
) -> TrafficMetrics:
    free_speed = max(free_flow_speed_kmh, 1.0)
    curr_speed = max(current_speed_kmh, 0.5)

    speed_ratio = min(1.0, curr_speed / free_speed)
    congestion_index = round(max(0.0, min(1.0, 1.0 - speed_ratio)), 4)

    raw_pred = (0.72 * congestion_index) + (0.28 * min(1.0, (peak_factor - 0.8) * 0.65))
    predicted_congestion = round(max(0.0, min(1.0, raw_pred)), 4)

    delay_hours = max(0.0, (length_km / curr_speed) - (length_km / free_speed))
    delay_seconds = int(round(delay_hours * 3600))

    if predicted_congestion < 0.25:
        traffic_state = "FLUID"
    elif predicted_congestion < 0.55:
        traffic_state = "MODERATE"
    else:
        traffic_state = "SATURATED"

    bottleneck_score = round(min(100.0, (predicted_congestion * 70.0) + min(30.0, delay_seconds / 30.0)), 1)

    return TrafficMetrics(
        speed_ratio=round(speed_ratio, 4),
        congestion_index=congestion_index,
        predicted_congestion=predicted_congestion,
        delay_seconds=delay_seconds,
        traffic_state=traffic_state,
        bottleneck_score=bottleneck_score,
    )
