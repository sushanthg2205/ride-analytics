from ride_analytics.ingestion.data_generator import run_data_generation

if __name__ == "__main__":
    run_data_generation(
        customer_count=10_000,
        driver_count=2_000,
        ride_count=100_000,
    )
