import psycopg

from ride_analytics.settings import settings


def get_connection():
    """Create and return a PostgreSQL database connection."""
    return psycopg.connect(settings.database_url)


def check_database_connection():
    """Verify PostgreSQL connectivity."""
    try:
        with get_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database(), version();")
                result = cursor.fetchone()

        return {
            "status": "connected",
            "database": result[0],
            "version": result[1],
        }

    except psycopg.Error as error:
        return {
            "status": "failed",
            "error": str(error),
        }
