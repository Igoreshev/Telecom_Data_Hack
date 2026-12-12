from logging import Logger
from sqlalchemy import text


class InfraSilverLoader:
    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.log = log

    def load_infra(self) -> None:
        query = """
        WITH dedup AS (
            SELECT
                tower_id,
                TRIM(region) AS region,
                TRIM(city) AS city,
                TRIM(technology) AS technology,
                CAST(installation_date AS DATE) AS installation_date,
                TRIM(equipment_type) AS equipment_type,
                TRIM(vendor) AS vendor,
                ROW_NUMBER() OVER (PARTITION BY tower_id ORDER BY _loaded_at DESC) AS rn
            FROM raw.network_infrastructure
            WHERE tower_id IS NOT NULL
              AND NULLIF(TRIM(region), '') IS NOT NULL
              AND NULLIF(TRIM(city), '') IS NOT NULL
        )
        INSERT INTO silver.network_infrastructure (
            tower_id, region, city, technology, installation_date, equipment_type, vendor
        )
        SELECT tower_id, region, city, technology, installation_date, equipment_type, vendor
        FROM dedup
        WHERE rn = 1
        ON CONFLICT (tower_id) DO UPDATE SET
            region = EXCLUDED.region,
            city = EXCLUDED.city,
            technology = EXCLUDED.technology,
            installation_date = EXCLUDED.installation_date,
            equipment_type = EXCLUDED.equipment_type,
            vendor = EXCLUDED.vendor,
            _loaded_at = CURRENT_TIMESTAMP;
        """
        with self.engine.begin() as conn:
            res = conn.execute(text(query))
        self.log.info(f"Loaded/updated {res.rowcount} rows in silver.network_infrastructure")