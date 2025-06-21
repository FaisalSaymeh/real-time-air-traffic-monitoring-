Step-1:

Make sure the following tools are installed on your machine:

    Docker

    Docker Compose

    Python 3.10+ 

    Optional (VPN) Recommended (Proton VPN)

Step-2:

cd "The Project File Path"

Step-3:

To build and start all the services "docker-compose up --build -d"

Step-4:

Open the Dashboard "http://localhost:8501"

Step-5:

To turn off the Docker "docker-compose down"


Extra:

To view the live log output "docker logs -f opensky-fetcher"


To check Database:

docker exec -it timescaledb psql -U postgres -d air_traffic


SELECT * FROM processed_aircraft_data ORDER BY timestamp DESC LIMIT 5;

SELECT * FROM alerts ORDER BY timestamp DESC LIMIT 5;

SELECT * FROM statistical_anomalies ORDER BY timestamp DESC LIMIT 10;
