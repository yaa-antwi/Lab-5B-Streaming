"""Sample Docker CPU and memory during an isolated workload."""
import json
import math
import re
import statistics
import subprocess
import threading
import time


class ResourceMonitor:
    def __init__(self, spark_container, database_container):
        self.containers = {"spark": spark_container, "postgresql": database_container}
        self.samples = {label: [] for label in self.containers}
        self.errors = []
        self.stop_event = threading.Event()
        self.complete = False

    @staticmethod
    def memory_mib(value):
        match = re.fullmatch(r"([\d.]+)\s*(B|KiB|MiB|GiB|TiB|kB|MB|GB|TB)", value.strip())
        if not match:
            raise ValueError(f"Unsupported memory value: {value}")
        factors = {"B": 1 / 1024**2, "KiB": 1 / 1024, "MiB": 1,
                   "GiB": 1024, "TiB": 1024**2, "kB": 1000 / 1024**2,
                   "MB": 1000**2 / 1024**2, "GB": 1000**3 / 1024**2,
                   "TB": 1000**4 / 1024**2}
        return float(match[1]) * factors[match[2]]

    def collect(self):
        while not self.stop_event.is_set():
            try:
                result = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}",
                     *self.containers.values()],
                    capture_output=True, text=True, encoding="utf-8",
                    timeout=15, check=True,
                )
                observed = {}
                for line in result.stdout.splitlines():
                    if not line.strip():
                        continue
                    row = json.loads(line)
                    for label, container in self.containers.items():
                        if row["Name"] == container or container.startswith(row["ID"]):
                            if label in observed:
                                raise ValueError(f"Duplicate sample: {label}")
                            cpu = float(row["CPUPerc"].rstrip("%"))
                            memory = self.memory_mib(row["MemUsage"].split("/")[0])
                            if not all(math.isfinite(v) and v >= 0 for v in (cpu, memory)):
                                raise ValueError(f"Invalid sample: {label}")
                            observed[label] = (cpu, memory)
                if set(observed) != set(self.containers):
                    raise ValueError("Missing container observation")
                timestamp = time.monotonic()
                for label, (cpu, memory) in observed.items():
                    self.samples[label].append((timestamp, cpu, memory))
            except Exception as error:
                self.errors.append(str(error))
            self.stop_event.wait(1)

    def __enter__(self):
        self.thread = threading.Thread(target=self.collect, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.stop_event.set()
        self.thread.join()
        self.complete = exc_type is None and not self.errors
        print("\nRESOURCE MEASUREMENT")
        for label, samples in self.samples.items():
            prefix = label.upper()
            print(f"{prefix}_SAMPLES={len(samples)}")
            if len(samples) < 2:
                self.complete = False
                continue
            cpu = [sample[1] for sample in samples]
            memory = [sample[2] for sample in samples]
            print(f"{prefix}_OBSERVATION_SECONDS={samples[-1][0] - samples[0][0]:.3f}")
            print(f"{prefix}_MEAN_SAMPLED_CPU_PERCENT={statistics.mean(cpu):.2f}")
            print(f"{prefix}_PEAK_SAMPLED_CPU_PERCENT={max(cpu):.2f}")
            print(f"{prefix}_PEAK_SAMPLED_MEMORY_MIB={max(memory):.2f}")
            if label == "spark":
                print(f"SPARK_MEAN_CPU_ALLOCATION_PERCENT={statistics.mean(cpu) / 2:.2f}")
                print(f"SPARK_OBSERVED_MEMORY_HEADROOM_MIB={4096 - max(memory):.2f}")
        print(f"RESOURCE_SAMPLE_ERRORS={len(self.errors)}")
        for error in self.errors:
            print(f"RESOURCE_SAMPLE_ERROR={error}")
        print("RESOURCE_MEASUREMENT=PASS" if self.complete else "RESOURCE_MEASUREMENT=INCOMPLETE")
        return False
