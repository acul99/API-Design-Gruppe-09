"""Start all four services; Ctrl+C stops the child processes."""
import time
from runtime import Cluster, ROOT


def main():
    try:
        with Cluster(log_dir=ROOT / "output" / "logs") as cluster:
            print("Vier Dienste bereit: Session :50051, Point :50052, Tariff :50053, Metering :50054", flush=True)
            print("Logs: output/logs. Neues Terminal: python client.py create CP-001", flush=True)
            print("Strg+C beendet alle vier Prozesse.", flush=True)
            while True:
                for name, process in cluster.processes.items():
                    if process.poll() is not None:
                        raise RuntimeError(f"Dienst {name} ausgefallen; siehe output/logs/{name}.log")
                time.sleep(0.2)
    except KeyboardInterrupt:
        print("Dienste beendet.")


if __name__ == "__main__":
    main()
