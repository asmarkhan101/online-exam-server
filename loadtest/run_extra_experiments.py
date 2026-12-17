"""Additional targeted measurements: 30s autosave steady-state (2,000 clients) and 0s submit spike."""

import json
import os
from loadtest.run_experiments import run_case


def main():
    extra = []
    # 1. Realistic 2,000 simultaneous students with 30-second autosave interval (staggered login over 10s)
    extra.append(
        run_case(
            "E1b_async_autosave30s_2000",
            "app.server_async",
            19001,
            [
                "--scenario",
                "exam_flow",
                "--clients",
                "2000",
                "--burst-window",
                "30.0",
                "--save-rounds",
                "2",
                "--save-interval",
                "30.0",
                "--timeout",
                "30.0",
            ],
            extra_env={"EXAM_IDLE_TIMEOUT": "90"},
        )
    )

    # 2. Instantaneous 0-second 2,000-client SUBMIT spike
    extra.append(
        run_case(
            "E3b_async_submit_burst_0s",
            "app.server_async",
            19001,
            ["--scenario", "submit_burst", "--clients", "2000", "--burst-window", "0.0", "--timeout", "30.0"],
        )
    )
    extra.append(
        run_case(
            "E3b_threaded_submit_burst_0s",
            "app.server_threaded",
            19000,
            ["--scenario", "submit_burst", "--clients", "2000", "--burst-window", "0.0", "--timeout", "30.0"],
        )
    )

    out_path = os.path.join("logs/experiments", "extra_experiments.json")
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(extra, fh, indent=2)
    print("Saved", out_path)


if __name__ == "__main__":
    main()
