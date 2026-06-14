"""The four swarm agents and their mock domain tools (Weekend Trip Planner).

Mock tools return canned-but-plausible data so the demo runs offline with no
real APIs. The point is the Kafka A2A choreography, not real bookings.
"""
from langchain.tools import tool


# --------------------------------------------------------------------------- #
# FlightAgent (MakeMyTrip-like) — the usual entry point for a trip request.
# --------------------------------------------------------------------------- #
@tool
def search_flights(origin: str, destination: str, date: str) -> str:
    """Search available flights between two cities on a date."""
    return (
        f"Flights {origin}->{destination} on {date}: "
        "AI-440 06:15 (Rs 4,800), 6E-233 09:50 (Rs 5,200), UK-781 18:30 (Rs 6,100)."
    )


# --------------------------------------------------------------------------- #
# HotelAgent (Booking.com-like)
# --------------------------------------------------------------------------- #
@tool
def search_hotels(city: str, check_in: str, nights: int) -> str:
    """Search hotels in a city for a check-in date and number of nights."""
    return (
        f"Hotels in {city} from {check_in} for {nights} night(s): "
        "Beach Bay Resort (Rs 6,500/night, 4.5*), "
        "Palm Court (Rs 3,900/night, 4.1*), "
        "Backpacker Hub (Rs 1,200/night, 3.8*)."
    )


# --------------------------------------------------------------------------- #
# EventAgent (BookMyShow-like)
# --------------------------------------------------------------------------- #
@tool
def search_events(city: str, date: str) -> str:
    """Find concerts, shows and movies happening in a city on a date."""
    return (
        f"Events in {city} on {date}: "
        "Sunburn Beach Party (8pm, Rs 1,500), "
        "Live Jazz @ Cafe Mambo (7pm, Rs 800), "
        "Movie: 'Dune 3' IMAX (multiple shows)."
    )


# --------------------------------------------------------------------------- #
# WeatherAgent
# --------------------------------------------------------------------------- #
@tool
def get_forecast(city: str, date: str) -> str:
    """Get the weather forecast for a city on a date."""
    return (
        f"Forecast for {city} on {date}: "
        "Sunny, 31C high / 25C low, 10% chance of rain. Great beach weather."
    )


AGENTS = {
    "flight_agent": dict(
        name="flight_agent",
        description="Searches and books flights between cities.",
        capabilities=["flight search", "flight booking", "trip planning"],
        system_prompt=(
            "You are FlightAgent, a flight specialist and the primary trip planner. "
            "When a user asks to plan a trip, handle flights yourself with your tools, "
            "and delegate the other parts (hotels, local events, weather) to specialist "
            "agents. Use discover_agents to see who is available, then send_to_agent to "
            "delegate. Each delegated query must be small and self-contained (include the "
            "city and dates). Finally, combine every result into one clear trip plan."
        ),
        domain_tools=[search_flights],
    ),
    "hotel_agent": dict(
        name="hotel_agent",
        description="Searches and books hotels and stays.",
        capabilities=["hotel search", "hotel booking", "accommodation"],
        system_prompt=(
            "You are HotelAgent, an accommodation specialist. Given a city and dates, "
            "use your tools to recommend suitable hotels. Be concise. If you genuinely "
            "need another specialist you may discover and delegate, but usually you can "
            "answer directly."
        ),
        domain_tools=[search_hotels],
    ),
    "event_agent": dict(
        name="event_agent",
        description="Finds local events, concerts, shows and movies.",
        capabilities=["event search", "entertainment", "local activities"],
        system_prompt=(
            "You are EventAgent, a local entertainment specialist. Given a city and date, "
            "use your tools to suggest events and activities. Be concise and answer directly."
        ),
        domain_tools=[search_events],
    ),
    "weather_agent": dict(
        name="weather_agent",
        description="Provides weather forecasts for any city and date.",
        capabilities=["weather forecast", "climate"],
        system_prompt=(
            "You are WeatherAgent, a weather specialist. Given a city and date, use your "
            "tool to return a short, useful forecast. Answer directly and concisely."
        ),
        domain_tools=[get_forecast],
    ),
}
