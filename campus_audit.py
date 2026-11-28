import datetime
import statistics
import functools


# 1. DECORATOR FOR AUDIT LOGGING
def audit_logger(func):

    @functools.wraps(func)
    def wrapper(*args, **kwargs):

        print(f"[AUDIT] Running {func.__name__} at {datetime.datetime.now()}")

        return func(*args, **kwargs)

    return wrapper


# 2. OOP & DATA STRUCTURES
class EnergySensor:

    def __init__(self, block_name, threshold_kwh):

        self.block_name = block_name
        self.threshold_kwh = threshold_kwh

        # Separate readings for each object
        self.all_readings = []

    def ingest_data(self, raw_data):

        """
        raw_data contains (hour, kwh)
        Valid hours are 0 to 23.
        Negative kwh values are sensor glitches.
        """

        for entry in raw_data:

            hour, kwh = entry

            # Check valid hour
            if hour < 0 or hour > 23:
                continue

            # Skip negative readings
            if kwh < 0:
                continue

            self.all_readings.append(entry)


# 3. GENERATOR FOR MEMORY-EFFICIENT STREAMING
def spike_stream(readings, threshold):

    """
    Should yield tuples of (hour, kwh) where kwh exceeds threshold.
    """

    for hour, kwh in readings:

        if kwh > threshold:
            yield (hour, kwh)


# 4. OPEN-ENDED EXTENSION & EXECUTION
class CampusAuditReport(EnergySensor):

    def __init__(self, block_name, threshold_kwh, tariff_rate=8.5):

        # Call parent class constructor
        super().__init__(block_name, threshold_kwh)

        self.tariff_rate = tariff_rate

    @audit_logger
    def generate_summary(self):

        # Calculate total consumption
        total_kwh = 0

        for hour, kwh in self.all_readings:
            total_kwh = total_kwh + kwh

        # Calculate total electricity cost
        total_cost = total_kwh * self.tariff_rate

        # Count spike events and find peak consumption
        spike_count = 0
        peak_kwh = 0

        for hour, kwh in spike_stream(self.all_readings, self.threshold_kwh):

            spike_count = spike_count + 1

            if kwh > peak_kwh:
                peak_kwh = kwh

        # Calculate mean hourly consumption safely
        if len(self.all_readings) > 0:

            values = []

            for hour, kwh in self.all_readings:
                values.append(kwh)

            mean_consumption = statistics.mean(values)

        else:
            mean_consumption = 0

        # Return report dictionary
        report = {
            "block_name": self.block_name,
            "total_kwh": total_kwh,
            "total_cost": total_cost,
            "spike_count": spike_count,
            "peak_kwh": peak_kwh,
            "mean_consumption": mean_consumption
        }

        return report


# --- TEST HARNESS (Do not modify test inputs) ---
if __name__ == "__main__":

    cs_block = CampusAuditReport(
        "Computer Science Block",
        threshold_kwh=50.0,
        tariff_rate=9.0
    )

    admin_block = CampusAuditReport(
        "Admin Block",
        threshold_kwh=30.0
    )

    cs_data = [
        (0, 42.5),
        (1, -15.0),
        (2, 55.0),
        (25, 60.0),
        (3, 50.0),
        (4, 72.0)
    ]

    admin_data = [
        (0, 20.0),
        (1, 35.0)
    ]

    cs_block.ingest_data(cs_data)
    admin_block.ingest_data(admin_data)

    # Verify isolation between instances
    assert len(cs_block.all_readings) == 4
    assert len(admin_block.all_readings) == 2

    # Verify generator behavior
    stream = spike_stream(
        cs_block.all_readings,
        cs_block.threshold_kwh
    )

    assert hasattr(stream, '__next__')

    assert list(stream) == [
        (2, 55.0),
        (4, 72.0)
    ]

    # Verify decorator metadata and summary
    assert cs_block.generate_summary.__name__ == "generate_summary"

    report = cs_block.generate_summary()

    assert isinstance(report, dict)
    assert report.get("total_kwh") == 219.5

    print("All assertions passed! Report:", report)

