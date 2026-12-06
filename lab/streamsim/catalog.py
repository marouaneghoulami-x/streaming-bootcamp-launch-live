"""The 5 use cases of the demo. ILLUSTRATIVE scenarios with SIMULATED data: not the companies' real data or systems."""

COMPANIES = {
    "cdm": {
        "name": "Crédit du Maroc", "domain": "Banking", "icon": "🏦", "topic": "cdm.card.transactions",
        "use_case": "Card fraud detection in real time",
        "event": "a card payment or withdrawal (card, amount, merchant, country, channel)",
        "why": ["A stolen card is emptied in minutes: a nightly batch finds the fraud after the money is gone.",
                "Each payment must be scored while the terminal waits (milliseconds to seconds).",
                "Rules need memory per card (velocity, impossible travel): stateful stream processing."],
        "batch": "Nightly batch at 02:00: fraud found the next morning, after the cash-out.",
    },
    "orange": {
        "name": "Orange Maroc", "domain": "Telecom", "icon": "📶", "topic": "orange.network.cells",
        "use_case": "Network monitoring: detect a degraded cell cluster",
        "event": "a KPI report of one cell every 5 s (dropped calls, throughput, users)",
        "why": ["Every minute of outage means dropped calls, complaints and churn.",
                "Millions of KPI records per hour: you aggregate per city and window, continuously.",
                "Engineers must be paged before customers call the support line."],
        "batch": "Daily network report: the outage shows up in the next morning's dashboard.",
    },
    "ocp": {
        "name": "OCP Group", "domain": "Industry · IoT", "icon": "🏭", "topic": "ocp.plant.sensors",
        "use_case": "Predictive maintenance on pumps and conveyors",
        "event": "a sensor reading every 2 s (vibration, temperature, pressure) per asset",
        "why": ["A bearing degrades over hours, then fails: the trend is visible in the vibration stream.",
                "An unplanned stop of a slurry pump or a conveyor stops a production line.",
                "Sensors never stop: windows, rolling averages and trends over an endless stream."],
        "batch": "Daily sensor extract: the drift is seen after the breakdown.",
    },
    "oncf": {
        "name": "ONCF", "domain": "Rail transport", "icon": "🚄", "topic": "oncf.train.positions",
        "use_case": "Live delays and passenger notifications",
        "event": "a train position and delay every 5 s (line, next station, passengers)",
        "why": ["Passengers want to know about a delay before they leave home, not on the platform.",
                "One incident delays every train behind it: the cascade must be seen line by line.",
                "Station boards, the app and connections all depend on the same live data."],
        "batch": "Punctuality report the next day: useful for statistics, useless for the passenger.",
    },
    "marjane": {
        "name": "Marjane", "domain": "Retail", "icon": "🛒", "topic": "marjane.pos.sales",
        "use_case": "Live sales and stock-out prediction",
        "event": "a checkout line (store, product, quantity, price) and stock updates",
        "why": ["A promotion can empty a shelf in minutes: the empty shelf is lost sales.",
                "Live sales per store drive replenishment, staffing and promotions.",
                "Stock = last count - sales since: a running computation over the sales stream."],
        "batch": "Sales loaded overnight: the stock-out is found when the shelf is already empty.",
    },
}
