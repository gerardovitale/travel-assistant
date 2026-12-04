import os
from datetime import timedelta

# Supported environment variables (all optional — defaults shown below):
#
#   SPAIN_FUEL_API_BASE_URLS          (empty -> spain_fuel_api.DATA_SOURCE_BASE_URLS) comma-separated https:// hosts
#   INGESTOR_MAX_SNAPSHOT_AGE_HOURS   36

# Lets an operator swap gov API hosts during an outage without a code release. spain_fuel_api strips
# entries and drops blank/non-https ones, falling back to its defaults when none remain.
SPAIN_FUEL_API_BASE_URLS = os.environ.get("SPAIN_FUEL_API_BASE_URLS", "").split(",")

# Live snapshots older than this are rejected (fails over to the next host).
MAX_SNAPSHOT_AGE = timedelta(hours=int(os.environ.get("INGESTOR_MAX_SNAPSHOT_AGE_HOURS", "36")))

# Gap-fill fetch budget: lighter than the live fetch so the whole window stays within the job timeout.
GAP_FILL_FETCH_KWARGS = {"curl_timeout": 60, "max_retries": 2, "retry_base_delay": 5}
