from dataclasses import dataclass


@dataclass(frozen=True)
class RoadSegment:
    segment_id: str
    corridor: str
    direction: str
    lanes: int
    speed_limit_kmh: int


SEGMENTS = (
    RoadSegment("ORR-E", "Outer Ring Road", "Eastbound", 4, 60),
    RoadSegment("ORR-W", "Outer Ring Road", "Westbound", 4, 60),
    RoadSegment("HOS-N", "Hosur Road", "Northbound", 3, 60),
    RoadSegment("HOS-S", "Hosur Road", "Southbound", 3, 60),
    RoadSegment("AIR-N", "Airport Road", "Northbound", 4, 80),
    RoadSegment("AIR-S", "Airport Road", "Southbound", 4, 80),
    RoadSegment("OLD-E", "Old Madras Road", "Eastbound", 3, 50),
    RoadSegment("OLD-W", "Old Madras Road", "Westbound", 3, 50),
)
WEATHER = ("CLEAR", "CLOUDY", "RAIN")
